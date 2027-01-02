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

package org.apache.iotdb.db.pipe.source;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMetaInAgent;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.plugin.configuraion.PipeTaskRuntimeConfiguration;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSourceRuntimeEnvironment;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.event.ProgressReportEvent;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.connection.PipeEventCollector;
import org.apache.iotdb.db.pipe.event.common.deletion.PipeDeleteDataNodeEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeInsertNodeTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.event.realtime.PipeRealtimeEvent;
import org.apache.iotdb.db.pipe.event.realtime.PipeRealtimeEventFactory;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionHybridSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionLogSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionTsFileSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeTsFileEpochProgressIndexAndFlushManager;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.epoch.TsFileEpoch;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeInsertionDataNodeListener;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

public class PipeRealtimeExtractTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeRealtimeExtractTest.class);
  private static final String TEST_PIPE_NAME = "test_degraded_status_pipe";
  private static final String CONSENSUS_TEST_PIPE_NAME = "__consensus.unit_test";
  private static final long TEST_PIPE_CREATION_TIME = 1L;
  private static final String TEST_REFERENCE_HOLDER = PipeRealtimeExtractTest.class.getName();
  private static final String DATABASE = "root.sg";

  private final int dataRegion1 = 1;
  private final int dataRegion2 = 2;
  private final String pattern1 = "root.sg.d";
  private final String pattern2 = "root.sg.d.a";
  private final String[] device = new String[] {"root", "sg", "d"};
  private final AtomicBoolean alive = new AtomicBoolean();
  private File tmpDir;
  private File tsFileDir;

  private ExecutorService writeService;
  private ExecutorService listenerService;
  private int dataNodeId;
  private double pipeTotalFloatingMemoryProportion;

  @Before
  public void setUp() throws Exception {
    dataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
    pipeTotalFloatingMemoryProportion =
        CommonDescriptor.getInstance().getConfig().getPipeTotalFloatingMemoryProportion();
    removeTestPipeMeta();
    writeService = Executors.newFixedThreadPool(2);
    listenerService = Executors.newFixedThreadPool(4);
    tmpDir = new File(Files.createTempDirectory("pipeRealtimeExtractor").toString());
    tsFileDir =
        new File(
            tmpDir.getPath()
                + File.separator
                + IoTDBConstant.SEQUENCE_FOLDER_NAME
                + File.separator
                + DATABASE);
  }

  @After
  public void tearDown() throws Exception {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(dataNodeId);
    CommonDescriptor.getInstance()
        .getConfig()
        .setPipeTotalFloatingMemoryProportion(pipeTotalFloatingMemoryProportion);
    writeService.shutdownNow();
    listenerService.shutdownNow();
    FileUtils.deleteFileOrDirectory(tmpDir);
    removeTestPipeMeta();
  }

  @Test
  public void testRealtimeExtractProcess() {
    // set up realtime extractor

    try (final PipeRealtimeDataRegionLogSource extractor0 = new PipeRealtimeDataRegionLogSource();
        final PipeRealtimeDataRegionHybridSource extractor1 =
            new PipeRealtimeDataRegionHybridSource();
        final PipeRealtimeDataRegionTsFileSource extractor2 =
            new PipeRealtimeDataRegionTsFileSource();
        final PipeRealtimeDataRegionHybridSource extractor3 =
            new PipeRealtimeDataRegionHybridSource()) {

      final PipeParameters parameters0 =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                }
              });
      final PipeParameters parameters1 =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern2);
                }
              });
      final PipeParameters parameters2 =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                }
              });
      final PipeParameters parameters3 =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern2);
                }
              });

      final PipeTaskRuntimeConfiguration configuration0 =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "1", 1, dataRegion1, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));
      final PipeTaskRuntimeConfiguration configuration1 =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "1", 1, dataRegion1, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));
      final PipeTaskRuntimeConfiguration configuration2 =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "1", 1, dataRegion2, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));
      final PipeTaskRuntimeConfiguration configuration3 =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "1", 1, dataRegion2, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));

      // Some parameters of extractor are validated and initialized during the validation process.
      extractor0.validate(new PipeParameterValidator(parameters0));
      extractor0.customize(parameters0, configuration0);
      extractor1.validate(new PipeParameterValidator(parameters1));
      extractor1.customize(parameters1, configuration1);
      extractor2.validate(new PipeParameterValidator(parameters2));
      extractor2.customize(parameters2, configuration2);
      extractor3.validate(new PipeParameterValidator(parameters3));
      extractor3.customize(parameters3, configuration3);

      final PipeRealtimeDataRegionSource[] extractors =
          new PipeRealtimeDataRegionSource[] {extractor0, extractor1, extractor2, extractor3};

      // start extractor 0, 1
      extractors[0].start();
      extractors[1].start();

      // test result of extractor 0, 1
      final int writeNum = 10;
      List<Future<?>> writeFutures =
          Arrays.asList(
              write2DataRegion(writeNum, dataRegion1, 0),
              write2DataRegion(writeNum, dataRegion2, 0));

      alive.set(true);
      List<Future<?>> listenFutures =
          Arrays.asList(
              listen(
                  extractors[0],
                  event -> event instanceof TabletInsertionEvent ? 1 : 2,
                  writeNum << 1),
              listen(extractors[1], event -> 1, writeNum));

      try {
        listenFutures.get(0).get(10, TimeUnit.MINUTES);
        listenFutures.get(1).get(10, TimeUnit.MINUTES);
      } catch (final TimeoutException e) {
        LOGGER.warn("Time out when listening extractor", e);
        alive.set(false);
        Assert.fail();
      }
      writeFutures.forEach(
          future -> {
            try {
              future.get();
            } catch (InterruptedException | ExecutionException e) {
              throw new RuntimeException(e);
            }
          });

      // start extractor 2, 3
      extractors[2].start();
      extractors[3].start();

      // test result of extractor 0 - 3
      writeFutures =
          Arrays.asList(
              write2DataRegion(writeNum, dataRegion1, writeNum),
              write2DataRegion(writeNum, dataRegion2, writeNum));

      alive.set(true);
      listenFutures =
          Arrays.asList(
              listen(
                  extractors[0],
                  event -> event instanceof TabletInsertionEvent ? 1 : 2,
                  writeNum << 1),
              listen(extractors[1], event -> 1, writeNum),
              listen(
                  extractors[2],
                  event -> event instanceof TabletInsertionEvent ? 1 : 2,
                  writeNum << 1),
              listen(extractors[3], event -> 1, writeNum));
      try {
        listenFutures.get(0).get(10, TimeUnit.MINUTES);
        listenFutures.get(1).get(10, TimeUnit.MINUTES);
        listenFutures.get(2).get(10, TimeUnit.MINUTES);
        listenFutures.get(3).get(10, TimeUnit.MINUTES);
      } catch (final TimeoutException e) {
        LOGGER.warn("Time out when listening extractor", e);
        alive.set(false);
        Assert.fail();
      }
      writeFutures.forEach(
          future -> {
            try {
              future.get();
            } catch (InterruptedException | ExecutionException e) {
              throw new RuntimeException(e);
            }
          });
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testListenToTsFileSkipsAssignerWithoutTsFileSource() throws Exception {
    try (final NoTsFileRealtimeDataRegionSource extractor =
        new NoTsFileRealtimeDataRegionSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                }
              });
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "1", 1, dataRegion1, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);
      extractor.start();

      final File dataRegionDir =
          new File(tsFileDir.getPath() + File.separator + dataRegion1 + File.separator + "0");
      final boolean ignored = dataRegionDir.mkdirs();
      final File tsFile = new File(dataRegionDir, "0-0-0-0.tsfile");
      Assert.assertTrue(tsFile.createNewFile());

      final TsFileResource resource = new TsFileResource(tsFile);
      resource.updateStartTime(
          IDeviceID.Factory.DEFAULT_FACTORY.create(
              String.join(TsFileConstant.PATH_SEPARATOR, device)),
          0);
      resource.close();

      PipeInsertionDataNodeListener.getInstance()
          .listenToTsFile(dataRegion1, DATABASE, resource, false);

      final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(1);
      while (System.currentTimeMillis() < deadline
          && extractor.getObservedTsFileEventCount() == 0) {
        TimeUnit.MILLISECONDS.sleep(10);
      }

      Assert.assertEquals(0, extractor.getObservedTsFileEventCount());
    }
  }

  @Test
  public void testHybridSourceReportsTsFileEpochDegradedStatus() throws Exception {
    registerTestPipeMeta();

    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                }
              });
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME,
                  TEST_PIPE_CREATION_TIME,
                  dataRegion1,
                  new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource resource = createTsFileResource(dataRegion1, "100-100-0-0.tsfile");
      final PipeRealtimeEvent tabletEvent =
          PipeRealtimeEventFactory.createRealtimeEvent(
              false, DATABASE, createInsertRowNode("degraded-tablet", "a"), resource);

      Assert.assertTrue(tabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(tabletEvent);
      Assert.assertEquals(Boolean.FALSE, getGlobalTsFileEpochDegraded());

      tabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertNull(extractor.supply());
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final PipeRealtimeEvent tsFileEvent =
          PipeRealtimeEventFactory.createRealtimeEvent(false, DATABASE, resource, false);

      Assert.assertTrue(tsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(tsFileEvent);
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final Event suppliedEvent = extractor.supply();
      Assert.assertTrue(suppliedEvent instanceof TsFileInsertionEvent);
      releaseSuppliedEvent(suppliedEvent);
      Assert.assertNull(getGlobalTsFileEpochDegraded());
    }

    Assert.assertNull(getGlobalTsFileEpochDegraded());
  }

  @Test
  public void testHybridSourceRegionLevelDowngradingIsPipeSpecific() throws Exception {
    try (final PipeRealtimeDataRegionHybridSource disabledExtractor =
            new PipeRealtimeDataRegionHybridSource();
        final PipeRealtimeDataRegionHybridSource enabledExtractor =
            new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters disabledParameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                }
              });
      final PipeParameters enabledParameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.EXTRACTOR_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });

      final PipeTaskRuntimeConfiguration disabledConfiguration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "region-level-downgrading-disabled",
                  TEST_PIPE_CREATION_TIME,
                  dataRegion1,
                  new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));
      final PipeTaskRuntimeConfiguration enabledConfiguration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  "region-level-downgrading-enabled",
                  TEST_PIPE_CREATION_TIME,
                  dataRegion1,
                  new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1)));

      disabledExtractor.validate(new PipeParameterValidator(disabledParameters));
      disabledExtractor.customize(disabledParameters, disabledConfiguration);
      enabledExtractor.validate(new PipeParameterValidator(enabledParameters));
      enabledExtractor.customize(enabledParameters, enabledConfiguration);

      Assert.assertFalse(isRegionLevelDowngradingEnabled(disabledExtractor));
      Assert.assertTrue(isRegionLevelDowngradingEnabled(enabledExtractor));
    }
  }

  @Test
  public void testHybridSourceRegionLevelDowngradingWaitsForTsFileCommit() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource firstResource = createTsFileResource(dataRegion1, "101-101-0-0.tsfile");
      final PipeRealtimeEvent firstTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("first-degraded-tablet", "a"),
                  firstResource),
              extractor,
              pipeTaskMeta);

      Assert.assertTrue(firstTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstTabletEvent);
      Assert.assertEquals(Boolean.FALSE, getGlobalTsFileEpochDegraded());

      firstTabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);

      // Queue a tablet from another epoch before the first epoch triggers region-level
      // downgrading. It should be buffered while the degraded TsFile is being sent.
      final TsFileResource secondResource = createTsFileResource(dataRegion1, "102-102-0-0.tsfile");
      final PipeRealtimeEvent secondTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("second-degraded-tablet", "a"),
                  secondResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(secondTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(secondTabletEvent);
      Assert.assertEquals(
          TsFileEpoch.State.USING_TABLET, secondTabletEvent.getTsFileEpoch().getState(extractor));

      Assert.assertNull(extractor.supply());
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());
      Assert.assertEquals(
          TsFileEpoch.State.USING_TABLET, secondTabletEvent.getTsFileEpoch().getState(extractor));
      Assert.assertFalse(secondTabletEvent.getEvent().isReleased());

      // Simulate that the buffered tablet is evicted before the previous degraded TsFile is
      // committed. The second epoch should then continue region-level downgrading with its TsFile.
      secondTabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);

      final PipeRealtimeEvent firstTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", firstResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstTsFileEvent);
      Assert.assertEquals(
          TsFileEpoch.State.USING_TSFILE, firstTsFileEvent.getTsFileEpoch().getState(extractor));

      final Event firstSuppliedTsFile = extractor.supply();
      Assert.assertTrue(firstSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final PipeRealtimeEvent secondTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", secondResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(secondTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(secondTsFileEvent);

      // The second TsFile stays in the source until the first TsFile is committed downstream.
      Assert.assertNull(extractor.supply());
      final PipeTsFileInsertionEvent suppliedFirstTsFile =
          (PipeTsFileInsertionEvent) firstSuppliedTsFile;
      suppliedFirstTsFile.registerGeneratedTabletInsertionEvent();
      suppliedFirstTsFile.registerGeneratedTabletInsertionEvent();
      suppliedFirstTsFile.markGeneratedTabletInsertionEventsParsingCompleted();
      final PipeRawTabletInsertionEvent firstGeneratedTabletEvent =
          createGeneratedTabletEvent(suppliedFirstTsFile, pipeTaskMeta, "first-generated");
      final PipeRawTabletInsertionEvent secondGeneratedTabletEvent =
          createGeneratedTabletEvent(suppliedFirstTsFile, pipeTaskMeta, "second-generated");
      Assert.assertTrue(firstGeneratedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertTrue(secondGeneratedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertTrue(suppliedFirstTsFile.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
      commitSuppliedEvent(firstGeneratedTabletEvent, commitManager);
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());
      Assert.assertEquals(2, getActiveTsFileEpochCount(extractor));
      Assert.assertEquals(1, getInFlightTsFileCount(extractor));
      commitSuppliedEvent(secondGeneratedTabletEvent, commitManager);
      Assert.assertEquals(1, getActiveTsFileEpochCount(extractor));
      Assert.assertEquals(0, getInFlightTsFileCount(extractor));
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final Event secondSuppliedTsFile = extractor.supply();
      Assert.assertTrue(secondSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      commitSuppliedEvent(secondSuppliedTsFile, commitManager);
      Assert.assertEquals(0, getActiveTsFileEpochCount(extractor));
      Assert.assertEquals(0, getInFlightTsFileCount(extractor));
      Assert.assertNull(getGlobalTsFileEpochDegraded());
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testGeneratedTabletTransferWaitsForAllTabletCommits() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    final String dedupScopeId = "generated-tablet-transfer-test";
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try {
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final TsFileResource resource = createTsFileResource(dataRegion1, "110-110-0-0.tsfile");
      final PipeTsFileInsertionEvent tsFileEvent =
          new PipeTsFileInsertionEvent(false, "root.sg", resource, false)
              .shallowCopySelfAndBindPipeTaskMetaForProgressReport(
                  TEST_PIPE_NAME,
                  TEST_PIPE_CREATION_TIME,
                  pipeTaskMeta,
                  null,
                  null,
                  null,
                  null,
                  null,
                  true,
                  Long.MIN_VALUE,
                  Long.MAX_VALUE);
      tsFileEvent.bindTsFileDedupScopeID(dedupScopeId);
      PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
          .registerResource(dataRegion1, dedupScopeId, resource);

      final AtomicBoolean transferred = new AtomicBoolean(false);
      tsFileEvent.addOnTransferredHook(() -> transferred.set(true));
      tsFileEvent.registerGeneratedTabletInsertionEvent();
      tsFileEvent.registerGeneratedTabletInsertionEvent();

      // The default PipeProcessor path iterates toTabletInsertionEvents() directly and does not
      // report parser completion. The source TsFile commit is still the boundary before generated
      // tablet commits.
      tsFileEvent.skipReportOnCommit();
      tsFileEvent.getOnCommittedHooks().forEach(Runnable::run);

      final PipeRawTabletInsertionEvent firstGeneratedTabletEvent =
          createGeneratedTabletEvent(tsFileEvent, pipeTaskMeta, "first", false);
      final PipeRawTabletInsertionEvent secondGeneratedTabletEvent =
          createGeneratedTabletEvent(tsFileEvent, pipeTaskMeta, "second", true);
      Assert.assertTrue(firstGeneratedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertTrue(secondGeneratedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));

      commitSuppliedEvent(firstGeneratedTabletEvent, commitManager);
      Assert.assertFalse(transferred.get());
      Assert.assertTrue(
          PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
              .containsTsFile(dataRegion1, dedupScopeId, resource.getTsFilePath()));

      commitSuppliedEvent(secondGeneratedTabletEvent, commitManager);
      Assert.assertTrue(transferred.get());
      Assert.assertFalse(
          PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
              .containsTsFile(dataRegion1, dedupScopeId, resource.getTsFilePath()));
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
      PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
          .clearProgressIndex(dataRegion1, dedupScopeId);
    }
  }

  @Test
  public void testGeneratedTabletTransferWaitsForDeferredGeneration() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final String dedupScopeId = "deferred-generated-tablet-transfer-test";
    try {
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final TsFileResource resource = createTsFileResource(dataRegion1, "111-111-0-0.tsfile");
      final PipeTsFileInsertionEvent tsFileEvent =
          new PipeTsFileInsertionEvent(false, "root.sg", resource, false)
              .shallowCopySelfAndBindPipeTaskMetaForProgressReport(
                  TEST_PIPE_NAME,
                  TEST_PIPE_CREATION_TIME,
                  pipeTaskMeta,
                  null,
                  null,
                  null,
                  null,
                  null,
                  true,
                  Long.MIN_VALUE,
                  Long.MAX_VALUE);
      tsFileEvent.bindTsFileDedupScopeID(dedupScopeId);

      final AtomicBoolean transferred = new AtomicBoolean(false);
      tsFileEvent.addOnTransferredHook(() -> transferred.set(true));
      tsFileEvent.markGeneratedTabletInsertionEventsParsingStarted();
      tsFileEvent.skipReportOnCommit();
      tsFileEvent.getOnCommittedHooks().forEach(Runnable::run);
      Assert.assertFalse(transferred.get());

      tsFileEvent.registerGeneratedTabletInsertionEvent();
      tsFileEvent.markGeneratedTabletInsertionEventsParsingCompleted();
      final PipeRawTabletInsertionEvent generatedTabletEvent =
          createGeneratedTabletEvent(tsFileEvent, pipeTaskMeta, "deferred");
      Assert.assertTrue(generatedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      commitSuppliedEvent(generatedTabletEvent, commitManager);
      Assert.assertTrue(transferred.get());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
      PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
          .clearProgressIndex(dataRegion1, dedupScopeId);
    }
  }

  @Test
  public void testHybridSourceClearsInFlightTsFileWhenSuppliedEventIsDiscarded() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource resource = createTsFileResource(dataRegion1, "112-112-0-0.tsfile");
      final PipeRealtimeEvent tabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false, "root.sg", createInsertRowNode("discarded-tsfile-tablet", "a"), resource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(tabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(tabletEvent);
      tabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertNull(extractor.supply());
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final PipeRealtimeEvent tsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", resource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(tsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(tsFileEvent);

      final Event suppliedTsFile = extractor.supply();
      Assert.assertTrue(suppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertEquals(1, getInFlightTsFileCount(extractor));

      ((EnrichedEvent) suppliedTsFile).clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertEquals(0, getInFlightTsFileCount(extractor));
      Assert.assertNull(getGlobalTsFileEpochDegraded());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testHybridSourceCompensatesForDiscardedGeneratedTabletEvents() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource resource = createTsFileResource(dataRegion1, "113-113-0-0.tsfile");
      final PipeRealtimeEvent tabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("discarded-generated-tablet", "a"),
                  resource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(tabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(tabletEvent);
      tabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertNull(extractor.supply());

      final PipeRealtimeEvent tsFileRealtimeEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", resource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(tsFileRealtimeEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(tsFileRealtimeEvent);
      final PipeTsFileInsertionEvent suppliedTsFile = (PipeTsFileInsertionEvent) extractor.supply();
      Assert.assertNotNull(suppliedTsFile);
      Assert.assertEquals(1, getInFlightTsFileCount(extractor));

      suppliedTsFile.registerGeneratedTabletInsertionEvent();
      suppliedTsFile.registerGeneratedTabletInsertionEvent();
      suppliedTsFile.markGeneratedTabletInsertionEventsParsingCompleted();
      final PipeRawTabletInsertionEvent firstGeneratedTablet =
          createGeneratedTabletEvent(suppliedTsFile, pipeTaskMeta, "discarded-first");
      final PipeRawTabletInsertionEvent secondGeneratedTablet =
          createGeneratedTabletEvent(suppliedTsFile, pipeTaskMeta, "discarded-second");
      firstGeneratedTablet.markAsGeneratedEventRegisteredWithSource();
      secondGeneratedTablet.markAsGeneratedEventRegisteredWithSource();
      Assert.assertTrue(firstGeneratedTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertTrue(secondGeneratedTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));

      commitManager.enrichWithCommitterKeyAndCommitId(
          suppliedTsFile, TEST_PIPE_CREATION_TIME, dataRegion1);
      Assert.assertTrue(suppliedTsFile.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
      firstGeneratedTablet.clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertEquals(1, getInFlightTsFileCount(extractor));
      secondGeneratedTablet.clearReferenceCount(TEST_REFERENCE_HOLDER);

      Assert.assertEquals(0, getInFlightTsFileCount(extractor));
      Assert.assertNull(getGlobalTsFileEpochDegraded());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testHybridSourceRegionLevelDowngradingResumesCompleteBufferedTablets()
      throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource firstResource = createTsFileResource(dataRegion1, "103-103-0-0.tsfile");
      final PipeRealtimeEvent firstTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("first-degraded-tablet", "a"),
                  firstResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstTabletEvent);
      firstTabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);

      final TsFileResource secondResource = createTsFileResource(dataRegion1, "104-104-0-0.tsfile");
      final PipeRealtimeEvent secondTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("fully-buffered-tablet", "a"),
                  secondResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(secondTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(secondTabletEvent);

      Assert.assertNull(extractor.supply());
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());
      Assert.assertEquals(
          TsFileEpoch.State.USING_TABLET, secondTabletEvent.getTsFileEpoch().getState(extractor));
      Assert.assertFalse(secondTabletEvent.getEvent().isReleased());

      final PipeRealtimeEvent firstTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", firstResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstTsFileEvent);
      final Event firstSuppliedTsFile = extractor.supply();
      Assert.assertTrue(firstSuppliedTsFile instanceof TsFileInsertionEvent);

      commitLastGeneratedTabletEvent(
          (PipeTsFileInsertionEvent) firstSuppliedTsFile, commitManager, pipeTaskMeta);
      Assert.assertEquals(Boolean.FALSE, getGlobalTsFileEpochDegraded());

      // The latest TsFile is still open. Since all of its requests survived in memory at the
      // commit boundary above, later writes of the same TsFile should immediately continue on the
      // realtime path instead of waiting for another flush.
      final PipeRealtimeEvent newRealtimeTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("new-realtime-tablet", "a"),
                  secondResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(newRealtimeTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(newRealtimeTabletEvent);

      final Event resumedTabletEvent = extractor.supply();
      Assert.assertTrue(resumedTabletEvent instanceof TabletInsertionEvent);
      Assert.assertSame(secondTabletEvent.getEvent(), resumedTabletEvent);
      Assert.assertEquals(Boolean.FALSE, getGlobalTsFileEpochDegraded());
      commitSuppliedEvent(resumedTabletEvent, commitManager);

      final Event newSuppliedTabletEvent = extractor.supply();
      Assert.assertTrue(newSuppliedTabletEvent instanceof TabletInsertionEvent);
      Assert.assertSame(newRealtimeTabletEvent.getEvent(), newSuppliedTabletEvent);
      Assert.assertEquals(Boolean.FALSE, getGlobalTsFileEpochDegraded());
      commitSuppliedEvent(newSuppliedTabletEvent, commitManager);

      final PipeRealtimeEvent secondTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", secondResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(secondTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(secondTsFileEvent);

      // The second TsFile is no longer needed because all of its tablets survived buffering.
      Assert.assertNull(extractor.supply());
      Assert.assertNull(getGlobalTsFileEpochDegraded());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testHybridSourceRegionLevelDowngradingOnlyCachesLatestTsFile() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource firstResource = createTsFileResource(dataRegion1, "107-107-0-0.tsfile");
      final PipeRealtimeEvent firstTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("first-degraded-tablet", "a"),
                  firstResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstTabletEvent);
      firstTabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);

      Assert.assertNull(extractor.supply());
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final TsFileResource secondResource = createTsFileResource(dataRegion1, "108-108-0-0.tsfile");
      final PipeRealtimeEvent secondTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("second-buffered-tablet", "a"),
                  secondResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(secondTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(secondTabletEvent);

      final PipeRealtimeEvent secondTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", secondResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(secondTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(secondTsFileEvent);

      final TsFileResource thirdResource = createTsFileResource(dataRegion1, "109-109-0-0.tsfile");
      final PipeRealtimeEvent thirdTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("latest-buffered-tablet", "a"),
                  thirdResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(thirdTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(thirdTabletEvent);

      // Once a newer epoch appears, the former tail is downgraded even if all its tablets are
      // still available. This bounds the region-level cache to the latest TsFile.
      Assert.assertEquals(
          TsFileEpoch.State.USING_TSFILE, secondTabletEvent.getTsFileEpoch().getState(extractor));
      Assert.assertTrue(secondTabletEvent.getEvent().isReleased());
      Assert.assertEquals(
          TsFileEpoch.State.USING_TABLET, thirdTabletEvent.getTsFileEpoch().getState(extractor));
      Assert.assertFalse(thirdTabletEvent.getEvent().isReleased());

      // Extract the first TsFile after the second one to verify that query priority, rather than
      // flush completion order, decides which file can pass downstream.
      final PipeRealtimeEvent firstTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", firstResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstTsFileEvent);

      final Event firstSuppliedTsFile = extractor.supply();
      Assert.assertTrue(firstSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertSame(firstTsFileEvent.getEvent(), firstSuppliedTsFile);
      commitSuppliedEvent(firstSuppliedTsFile, commitManager);

      final Event secondSuppliedTsFile = extractor.supply();
      Assert.assertTrue(secondSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertSame(secondTsFileEvent.getEvent(), secondSuppliedTsFile);
      commitSuppliedEvent(secondSuppliedTsFile, commitManager);

      Assert.assertEquals(Boolean.FALSE, getGlobalTsFileEpochDegraded());
      final Event resumedLatestTablet = extractor.supply();
      Assert.assertTrue(resumedLatestTablet instanceof TabletInsertionEvent);
      Assert.assertSame(thirdTabletEvent.getEvent(), resumedLatestTablet);
      commitSuppliedEvent(resumedLatestTablet, commitManager);

      final PipeRealtimeEvent thirdTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", thirdResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(thirdTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(thirdTsFileEvent);

      Assert.assertNull(extractor.supply());
      Assert.assertNull(getGlobalTsFileEpochDegraded());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testHybridSourceRegionLevelDowngradingFollowsQueryPriority() throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource loadedUnseqResource =
          createTsFileResource(dataRegion1, "100-3-0-0.tsfile");
      loadedUnseqResource.setSeq(false);
      final PipeRealtimeEvent loadedUnseqTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false, "root.sg", loadedUnseqResource, true),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(loadedUnseqTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(loadedUnseqTsFileEvent);

      final TsFileResource firstUnseqResource =
          createTsFileResource(dataRegion1, "200-2-0-0.tsfile");
      firstUnseqResource.setSeq(false);
      final PipeRealtimeEvent firstUnseqTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("first-unseq-degraded-tablet", "a"),
                  firstUnseqResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstUnseqTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));

      CommonDescriptor.getInstance().getConfig().setPipeTotalFloatingMemoryProportion(0);
      try {
        extractor.extract(firstUnseqTabletEvent);
      } finally {
        CommonDescriptor.getInstance()
            .getConfig()
            .setPipeTotalFloatingMemoryProportion(pipeTotalFloatingMemoryProportion);
      }
      Assert.assertEquals(
          TsFileEpoch.State.USING_TSFILE,
          firstUnseqTabletEvent.getTsFileEpoch().getState(extractor));
      firstUnseqTabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);

      final TsFileResource seqResource = createTsFileResource(dataRegion1, "300-10-0-0.tsfile");
      seqResource.setSeq(true);
      final PipeRealtimeEvent seqTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("lower-priority-seq-tail", "a"),
                  seqResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(seqTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(seqTabletEvent);

      final PipeRealtimeEvent seqTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", seqResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(seqTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(seqTsFileEvent);

      final PipeRealtimeEvent firstUnseqTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false, "root.sg", firstUnseqResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(firstUnseqTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(firstUnseqTsFileEvent);

      // Seq has lower query priority than every unseq file, so the previously undegraded realtime
      // tail must be promoted and sent before either unseq file. Within unseq, version 2 precedes
      // version 3 even though the loaded version-3 event was queued before downgrading started.
      final Event firstSuppliedTsFile = extractor.supply();
      Assert.assertTrue(firstSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertSame(seqTsFileEvent.getEvent(), firstSuppliedTsFile);
      seqTabletEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
      commitSuppliedEvent(firstSuppliedTsFile, commitManager);

      final Event secondSuppliedTsFile = extractor.supply();
      Assert.assertTrue(secondSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertSame(firstUnseqTsFileEvent.getEvent(), secondSuppliedTsFile);
      commitSuppliedEvent(secondSuppliedTsFile, commitManager);

      final Event thirdSuppliedTsFile = extractor.supply();
      Assert.assertTrue(thirdSuppliedTsFile instanceof TsFileInsertionEvent);
      Assert.assertSame(loadedUnseqTsFileEvent.getEvent(), thirdSuppliedTsFile);
      commitSuppliedEvent(thirdSuppliedTsFile, commitManager);

      Assert.assertNull(getGlobalTsFileEpochDegraded());
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testHybridSourceRegionLevelDowngradingPreservesPreviouslyQueuedEvents()
      throws Exception {
    registerTestPipeMeta();

    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    try (final PipeRealtimeDataRegionHybridSource extractor =
        new PipeRealtimeDataRegionHybridSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<String, String>() {
                {
                  put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
                  put(
                      PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
                      Boolean.TRUE.toString());
                }
              });
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      final PipeTaskRuntimeConfiguration configuration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta));

      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(parameters, configuration);

      final TsFileResource olderResource = createTsFileResource(dataRegion1, "105-105-0-0.tsfile");
      final PipeRealtimeEvent olderTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("queued-before-downgrading", "a"),
                  olderResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(olderTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(olderTabletEvent);

      // Seal the older epoch while leaving its tablet queued in the source.
      final PipeRealtimeEvent olderTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", olderResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(olderTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(olderTsFileEvent);

      final TsFileResource degradedResource =
          createTsFileResource(dataRegion1, "106-106-0-0.tsfile");
      final PipeRealtimeEvent degradedTabletEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false,
                  "root.sg",
                  createInsertRowNode("trigger-region-downgrading", "a"),
                  degradedResource),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(degradedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));

      CommonDescriptor.getInstance().getConfig().setPipeTotalFloatingMemoryProportion(0);
      try {
        extractor.extract(degradedTabletEvent);
      } finally {
        CommonDescriptor.getInstance()
            .getConfig()
            .setPipeTotalFloatingMemoryProportion(pipeTotalFloatingMemoryProportion);
      }
      Assert.assertEquals(
          TsFileEpoch.State.USING_TSFILE, degradedTabletEvent.getTsFileEpoch().getState(extractor));
      Assert.assertEquals(Boolean.TRUE, getGlobalTsFileEpochDegraded());

      final PipeRealtimeEvent degradedTsFileEvent =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false, "root.sg", degradedResource, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(degradedTsFileEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(degradedTsFileEvent);

      // The tablet that was already queued before downgrading must not be overtaken by the later
      // degraded TsFile.
      final Event firstSuppliedEvent = extractor.supply();
      Assert.assertTrue(firstSuppliedEvent instanceof TabletInsertionEvent);
      Assert.assertSame(olderTabletEvent.getEvent(), firstSuppliedEvent);
      commitSuppliedEvent(firstSuppliedEvent, commitManager);

      final Event secondSuppliedEvent = extractor.supply();
      Assert.assertTrue(secondSuppliedEvent instanceof TsFileInsertionEvent);
      Assert.assertSame(degradedTsFileEvent.getEvent(), secondSuppliedEvent);
      commitSuppliedEvent(secondSuppliedEvent, commitManager);

      Assert.assertNull(getGlobalTsFileEpochDegraded());
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testProgressReportsCannotPassAnUnsealedTsFile() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource source = createTsFileSourceForTest(null, meta)) {
      final TsFileResource pending = createTsFileResource(dataRegion1, "127-1-0-0.tsfile");
      pending.updateProgressIndex(new SimpleProgressIndex(1, 2));
      // Model the two notifications separately. The insert registers the file but has no output
      // (and hence no commit id) until its TsFile notification arrives.
      final PipeRealtimeEvent insert =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(
                  false, DATABASE, createInsertRowNode("pending", "a"), pending),
              source,
              meta);
      Assert.assertTrue(insert.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      source.extract(insert);
      Assert.assertNull(source.supply());
      Assert.assertNull(insert.getEvent().getCommitterKey());

      extractReport(source, meta, 1);
      commitSuppliedEvent(source.supply(), manager);
      Assert.assertEquals(new SimpleProgressIndex(1, 1), meta.getProgressIndex());

      extractReport(source, meta, 2);
      commitSuppliedEvent(source.supply(), manager);
      Assert.assertEquals(new SimpleProgressIndex(1, 1), meta.getProgressIndex());

      extractReport(source, meta, 1);
      extractReport(source, meta, 3);
      final ProgressReportEvent merged = (ProgressReportEvent) source.supply();
      Assert.assertEquals(new SimpleProgressIndex(1, 3), merged.getProgressIndex());
      Assert.assertNull(source.supply());
      commitSuppliedEvent(merged, manager);
      Assert.assertFalse(meta.getProgressIndex().isEqualOrAfter(pending.getMaxProgressIndex()));

      extractTsFileForTest(source, meta, pending, false);
      final PipeTsFileInsertionEvent file = (PipeTsFileInsertionEvent) source.supply();
      file.bindTsFileDedupScopeID(source.getTsFileDedupScopeID());
      commitSuppliedEvent(file, manager);
      // The guarded report (1,3) is merged into the pending file's commit, so progress does not
      // stop at the pending file's own (1,2).
      Assert.assertEquals(new SimpleProgressIndex(1, 3), meta.getProgressIndex());
      extractReport(source, meta, 4);
      commitSuppliedEvent(source.supply(), manager);
      Assert.assertEquals(new SimpleProgressIndex(1, 4), meta.getProgressIndex());
    } finally {
      manager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testFilteredDeleteCannotPassAnUnsealedTsFile() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(new SimpleProgressIndex(1, 1), 1);
    try (final PipeRealtimeDataRegionTsFileSource source =
        new PipeRealtimeDataRegionTsFileSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              Map.of(
                  PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.d.s1",
                  PipeSourceConstant.SOURCE_INCLUSION_KEY, "data.insert,data.delete"));
      source.validate(new PipeParameterValidator(parameters));
      source.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, meta)));
      Assert.assertTrue(source.shouldExtractDeletion());
      final TsFileResource pending = registerPendingFile(source);

      final DeleteDataNode node =
          new DeleteDataNode(
              new PlanNodeId("delete"),
              Collections.singletonList(new MeasurementPath("root.sg.d.s2")),
              Long.MIN_VALUE,
              Long.MAX_VALUE);
      node.setProgressIndex(new SimpleProgressIndex(1, 3));
      final PipeRealtimeEvent event =
          bindToTestPipe(PipeRealtimeEventFactory.createRealtimeEvent(node), source, meta);
      Assert.assertTrue(event.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      source.extract(event);
      final PipeDeleteDataNodeEvent delete = (PipeDeleteDataNodeEvent) source.supply();
      Assert.assertEquals(node.getProgressIndex(), delete.getProgressIndex());

      final UnboundedBlockingPendingQueue<Event> output =
          new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
      final PipeEventCollector collector =
          new PipeEventCollector(
              output,
              TEST_PIPE_CREATION_TIME,
              dataRegion1,
              source.getSourceId(),
              false,
              false,
              false);
      collector.collect(delete);
      Assert.assertEquals(0, output.size());
      Assert.assertTrue(collector.hasNoGeneratedEvent());
      Assert.assertTrue(collector.hasNoCollectInvocationAfterReset());
      // The processor commits the original event when filtering leaves no output.
      commitSuppliedEvent(delete, manager);
      Assert.assertTrue(delete.getCommitId() > 0);
      Assert.assertEquals(new SimpleProgressIndex(1, 1), meta.getProgressIndex());

      extractTsFileForTest(source, meta, pending, false);
      final PipeTsFileInsertionEvent file = (PipeTsFileInsertionEvent) source.supply();
      file.bindTsFileDedupScopeID(source.getTsFileDedupScopeID());
      commitSuppliedEvent(file, manager);
      Assert.assertEquals(delete.getCommitId() + 1, file.getCommitId());
      // The guarded delete (1,3) is merged into the pending file's commit.
      Assert.assertEquals(delete.getProgressIndex(), meta.getProgressIndex());
    } finally {
      manager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testProgressReportMergeRechecksTailAfterSupply() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource source = createTsFileSourceForTest(null, meta)) {
      registerPendingFile(source);
      final ProgressReportEvent first = extractReport(source, meta, 1);
      final CompletableFuture<Long> producerId = new CompletableFuture<>();
      final Future<ProgressReportEvent> producer;
      // The producer has read the old tail when it blocks on this monitor. Supply can
      // reenter the monitor and remove that tail before the producer resumes.
      synchronized (first) {
        producer =
            writeService.submit(
                () -> {
                  producerId.complete(Thread.currentThread().getId());
                  return extractReport(source, meta, 3);
                });
        final long id = producerId.get(10, TimeUnit.SECONDS);
        Awaitility.await()
            .atMost(10, TimeUnit.SECONDS)
            .until(
                () -> {
                  final ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(id);
                  return info != null
                      && info.getThreadState() == Thread.State.BLOCKED
                      && info.getLockInfo() != null
                      && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(first);
                });
        Assert.assertSame(first, source.supply());
      }
      final ProgressReportEvent second = producer.get(10, TimeUnit.SECONDS);
      Assert.assertEquals(new SimpleProgressIndex(1, 1), first.getProgressIndex());
      Assert.assertSame(second, source.supply());
      Assert.assertEquals(new SimpleProgressIndex(1, 3), second.getProgressIndex());
      Assert.assertNull(source.supply());
      commitSuppliedEvent(first, manager);
      Assert.assertEquals(new SimpleProgressIndex(1, 1), meta.getProgressIndex());
      commitSuppliedEvent(second, manager);
      Assert.assertEquals(new SimpleProgressIndex(1, 1), meta.getProgressIndex());
    } finally {
      manager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  private TsFileResource registerPendingFile(final PipeRealtimeDataRegionSource source)
      throws IOException {
    final TsFileResource pending = createTsFileResource(dataRegion1, "130-1-0-0.tsfile");
    pending.updateProgressIndex(new SimpleProgressIndex(1, 2));
    PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
        .registerResource(dataRegion1, source.getTsFileDedupScopeID(), pending);
    return pending;
  }

  private ProgressReportEvent extractReport(
      final PipeRealtimeDataRegionSource source, final PipeTaskMeta meta, final long index) {
    final ProgressReportEvent report =
        new ProgressReportEvent(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, meta);
    report.bindProgressIndex(new SimpleProgressIndex(1, index));
    Assert.assertTrue(report.increaseReferenceCount(TEST_REFERENCE_HOLDER));
    source.extract(PipeRealtimeEventFactory.createRealtimeEvent(report));
    return report;
  }

  @Test
  public void testGuardedTsFileRetiresOnlyAfterItsGeneratedTabletCommits() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource source = createTsFileSourceForTest(null, meta)) {
      final PipeTsFileEpochProgressIndexAndFlushManager keeper =
          PipeTsFileEpochProgressIndexAndFlushManager.getInstance();
      final String scope = source.getTsFileDedupScopeID();
      final TsFileResource low = createTsFileResource(dataRegion1, "128-1-0-0.tsfile");
      low.updateProgressIndex(new SimpleProgressIndex(1, 2));
      keeper.registerResource(dataRegion1, scope, low);
      final TsFileResource high = createTreeTsFileResource("128-2-0-0.tsfile");
      high.updateProgressIndex(new SimpleProgressIndex(1, 3));
      extractTsFileForTest(source, meta, high, false);
      final PipeTsFileInsertionEvent file = (PipeTsFileInsertionEvent) source.supply();
      file.bindTsFileDedupScopeID(scope);
      Assert.assertTrue(file.isShouldReportOnCommit());
      Assert.assertFalse(file.shouldReportGeneratedEventsOnCommit());
      final UnboundedBlockingPendingQueue<Event> output =
          new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
      final PipeEventCollector collector =
          new PipeEventCollector(
              output,
              TEST_PIPE_CREATION_TIME,
              dataRegion1,
              source.getSourceId(),
              true,
              false,
              false);
      collector.collect(file);
      Assert.assertEquals(1, output.size());
      final PipeRawTabletInsertionEvent tablet = (PipeRawTabletInsertionEvent) output.directPoll();
      Assert.assertTrue(tablet.isNeedToReport());
      Assert.assertFalse(tablet.isShouldReportOnCommit());
      Assert.assertTrue(file.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
      Assert.assertTrue(keeper.containsTsFile(dataRegion1, scope, high.getTsFilePath()));
      Assert.assertTrue(tablet.decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, meta.getProgressIndex());
      Assert.assertFalse(keeper.containsTsFile(dataRegion1, scope, high.getTsFilePath()));
      Assert.assertTrue(keeper.containsTsFile(dataRegion1, scope, low.getTsFilePath()));

      // Once the generated-tablet chain is complete, the guarded TsFile's progress is deferred.
      // The older pending file's commit must still report the higher progress.
      extractTsFileForTest(source, meta, low, false);
      final PipeTsFileInsertionEvent lowEvent = (PipeTsFileInsertionEvent) source.supply();
      lowEvent.bindTsFileDedupScopeID(scope);
      commitSuppliedEvent(lowEvent, manager);
      Assert.assertEquals(high.getMaxProgressIndex(), meta.getProgressIndex());
    } finally {
      manager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testDeferredProgressIsReportedAfterPendingTsFileRetires() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(CONSENSUS_TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource source =
        createTsFileSourceForTest(CONSENSUS_TEST_PIPE_NAME, null, meta)) {
      final PipeTsFileEpochProgressIndexAndFlushManager keeper =
          PipeTsFileEpochProgressIndexAndFlushManager.getInstance();
      final String scope = source.getTsFileDedupScopeID();
      final TsFileResource low = createTreeTsFileResource("129-1-0-0.tsfile");
      low.updateProgressIndex(new SimpleProgressIndex(0, 3));
      keeper.registerResource(dataRegion1, scope, low);
      final TsFileResource high = createTreeTsFileResource("129-2-0-0.tsfile");
      high.updateProgressIndex(new SimpleProgressIndex(1, 2));

      // Consensus pipes resolve the guard at commit time. The newer file remains reportable at
      // supply time, but its commit returns Minimum while the older file is pending and stores the
      // newer progress for a later commit.
      extractTsFileForTest(source, meta, high, false, CONSENSUS_TEST_PIPE_NAME);
      final PipeTsFileInsertionEvent highEvent = (PipeTsFileInsertionEvent) source.supply();
      highEvent.bindTsFileDedupScopeID(scope);
      Assert.assertTrue(highEvent.isShouldReportOnCommit());
      commitSuppliedEvent(highEvent, manager);
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, meta.getProgressIndex());
      Assert.assertFalse(keeper.containsTsFile(dataRegion1, scope, high.getTsFilePath()));
      Assert.assertTrue(keeper.containsTsFile(dataRegion1, scope, low.getTsFilePath()));

      // The older file's commit merges the deferred higher progress into its own commit, so one
      // commit id covers both files and the final progress is (1, 2) rather than (0, 3).
      extractTsFileForTest(source, meta, low, false, CONSENSUS_TEST_PIPE_NAME);
      final PipeTsFileInsertionEvent lowEvent = (PipeTsFileInsertionEvent) source.supply();
      lowEvent.bindTsFileDedupScopeID(scope);
      Assert.assertTrue(lowEvent.isShouldReportOnCommit());
      commitSuppliedEvent(lowEvent, manager);
      Assert.assertEquals(high.getMaxProgressIndex(), meta.getProgressIndex());
    } finally {
      manager.deregister(CONSENSUS_TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testGuardedInsertNodeTabletProgressIsMergedAtCommit() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(CONSENSUS_TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource source =
        createTsFileSourceForTest(CONSENSUS_TEST_PIPE_NAME, null, meta)) {
      final PipeTsFileEpochProgressIndexAndFlushManager keeper =
          PipeTsFileEpochProgressIndexAndFlushManager.getInstance();
      final String scope = source.getTsFileDedupScopeID();
      final TsFileResource low = createTreeTsFileResource("130-1-0-0.tsfile");
      low.updateProgressIndex(new SimpleProgressIndex(0, 3));
      keeper.registerResource(dataRegion1, scope, low);
      final TsFileResource highResource = createTreeTsFileResource("130-2-0-0.tsfile");
      highResource.updateProgressIndex(new SimpleProgressIndex(1, 2));

      final PipeRawTabletInsertionEvent tablet =
          createRawTabletEventForTest(CONSENSUS_TEST_PIPE_NAME, meta, highResource);
      Assert.assertTrue(tablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      final PipeRealtimeEvent wrapper = new PipeRealtimeEvent(tablet, null, null);
      final Method maySkip =
          PipeRealtimeDataRegionSource.class.getDeclaredMethod(
              "maySkipProgressIndexForRealtimeEvent", PipeRealtimeEvent.class);
      maySkip.setAccessible(true);
      maySkip.invoke(source, wrapper);
      Assert.assertTrue(tablet.isShouldReportOnCommit());

      commitSuppliedEvent(tablet, manager);
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, meta.getProgressIndex());

      extractTsFileForTest(source, meta, low, false, CONSENSUS_TEST_PIPE_NAME);
      final PipeTsFileInsertionEvent lowEvent = (PipeTsFileInsertionEvent) source.supply();
      lowEvent.bindTsFileDedupScopeID(scope);
      commitSuppliedEvent(lowEvent, manager);
      Assert.assertEquals(highResource.getMaxProgressIndex(), meta.getProgressIndex());
    } finally {
      manager.deregister(CONSENSUS_TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testGuardedInsertNodeSplitPropagatesResolver() throws Exception {
    final PipeEventCommitManager manager = PipeEventCommitManager.getInstance();
    manager.register(CONSENSUS_TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource source =
        createTsFileSourceForTest(CONSENSUS_TEST_PIPE_NAME, null, meta)) {
      final PipeTsFileEpochProgressIndexAndFlushManager keeper =
          PipeTsFileEpochProgressIndexAndFlushManager.getInstance();
      final String scope = source.getTsFileDedupScopeID();
      final TsFileResource low = createTreeTsFileResource("131-1-0-0.tsfile");
      low.updateProgressIndex(new SimpleProgressIndex(0, 3));
      keeper.registerResource(dataRegion1, scope, low);

      final InsertRowNode insertNode =
          new InsertRowNode(
              new PlanNodeId("guarded-insert-node"),
              new PartialPath(device),
              false,
              new String[] {"a"},
              new TSDataType[] {TSDataType.INT32},
              new MeasurementSchema[] {new MeasurementSchema("a", TSDataType.INT32)},
              0,
              new Object[] {1},
              false);
      insertNode.setProgressIndex(new SimpleProgressIndex(1, 2));
      final PipeRealtimeEvent boundParent =
          bindToTestPipe(
              new PipeRealtimeEvent(
                  new PipeInsertNodeTabletInsertionEvent(false, DATABASE, insertNode), null, null),
              source,
              meta,
              CONSENSUS_TEST_PIPE_NAME);
      final PipeInsertNodeTabletInsertionEvent parent =
          (PipeInsertNodeTabletInsertionEvent) boundParent.getEvent();
      final PipeRealtimeEvent wrapper = new PipeRealtimeEvent(parent, null, null);
      final Method maySkip =
          PipeRealtimeDataRegionSource.class.getDeclaredMethod(
              "maySkipProgressIndexForRealtimeEvent", PipeRealtimeEvent.class);
      maySkip.setAccessible(true);
      maySkip.invoke(source, wrapper);
      Assert.assertTrue(parent.isShouldReportOnCommit());
      Assert.assertTrue(parent.shouldParseTimeOrPattern());
      Assert.assertEquals(CONSENSUS_TEST_PIPE_NAME, parent.getPipeName());
      Assert.assertEquals(new SimpleProgressIndex(1, 2), parent.getProgressIndex());

      final UnboundedBlockingPendingQueue<Event> output =
          new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
      final PipeEventCollector collector =
          new PipeEventCollector(
              output,
              TEST_PIPE_CREATION_TIME,
              dataRegion1,
              source.getSourceId(),
              false,
              false,
              false);
      collector.collect(parent);
      Assert.assertTrue(output.size() > 0);
      while (output.size() > 0) {
        final PipeRawTabletInsertionEvent child = (PipeRawTabletInsertionEvent) output.directPoll();
        Assert.assertTrue(child.decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
      }
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, meta.getProgressIndex());

      extractTsFileForTest(source, meta, low, false, CONSENSUS_TEST_PIPE_NAME);
      final PipeTsFileInsertionEvent lowEvent = (PipeTsFileInsertionEvent) source.supply();
      lowEvent.bindTsFileDedupScopeID(scope);
      commitSuppliedEvent(lowEvent, manager);
      Assert.assertEquals(new SimpleProgressIndex(1, 2), meta.getProgressIndex());
    } finally {
      manager.deregister(CONSENSUS_TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceRegionLevelDowngradingUsesPipeParameters() throws Exception {
    for (final String key :
        Arrays.asList(
            null,
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY,
            PipeSourceConstant.EXTRACTOR_REALTIME_REGION_LEVEL_DOWNGRADING_KEY)) {
      final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
      try (final PipeRealtimeDataRegionTsFileSource extractor =
          createTsFileSourceForTest(key, pipeTaskMeta)) {
        final String prefix = key == null ? "120" : key.startsWith("source") ? "121" : "122";
        final PipeRealtimeEvent firstEvent =
            extractTsFileForTest(
                extractor,
                pipeTaskMeta,
                createTsFileResource(dataRegion1, prefix + "-1-0-0.tsfile"),
                false);
        final PipeRealtimeEvent secondEvent =
            extractTsFileForTest(
                extractor,
                pipeTaskMeta,
                createTsFileResource(dataRegion1, prefix + "-2-0-0.tsfile"),
                false);
        Assert.assertSame(firstEvent.getEvent(), extractor.supply());
        if (key == null) {
          Assert.assertSame(secondEvent.getEvent(), extractor.supply());
        } else {
          Assert.assertNull(extractor.supply());
        }
        firstEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
        if (key != null) {
          Assert.assertSame(secondEvent.getEvent(), extractor.supply());
        }
        secondEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
      }
    }
  }

  @Test
  public void testTsFileSourceRegionLevelDowngradingSuppliesHeartbeatWhileTsFileIsInFlight()
      throws Exception {
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        createTsFileSourceForTest(
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, pipeTaskMeta)) {
      final SimpleProgressIndex firstProgressIndex = new SimpleProgressIndex(1, 1);
      final SimpleProgressIndex secondProgressIndex = new SimpleProgressIndex(1, 2);
      final TsFileResource firstResource = createTsFileResource(dataRegion1, "123-1-0-0.tsfile");
      final TsFileResource secondResource = createTsFileResource(dataRegion1, "123-2-0-0.tsfile");
      firstResource.updateProgressIndex(firstProgressIndex);
      secondResource.updateProgressIndex(secondProgressIndex);
      final PipeRealtimeEvent firstEvent =
          extractTsFileForTest(extractor, pipeTaskMeta, firstResource, false);
      final PipeRealtimeEvent secondEvent =
          extractTsFileForTest(extractor, pipeTaskMeta, secondResource, false);
      // Match the assigner binding so successful commits retire the source's deduplication entries.
      ((PipeTsFileInsertionEvent) firstEvent.getEvent())
          .bindTsFileDedupScopeID(extractor.getTsFileDedupScopeID());
      ((PipeTsFileInsertionEvent) secondEvent.getEvent())
          .bindTsFileDedupScopeID(extractor.getTsFileDedupScopeID());
      final PipeRealtimeEvent heartbeat =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(dataRegion1, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(heartbeat.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(heartbeat);
      final PipeRealtimeEvent completionBarrier =
          bindToTestPipe(
              PipeRealtimeEventFactory.createCompletionBarrierEvent(dataRegion1),
              extractor,
              pipeTaskMeta);
      completionBarrier.getEvent().bindSource(extractor.getSourceId());
      final AtomicBoolean completionBarrierCommitted = new AtomicBoolean(false);
      completionBarrier.getEvent().addOnCommittedHook(() -> completionBarrierCommitted.set(true));
      Assert.assertTrue(completionBarrier.getEvent().needToCommit());
      Assert.assertTrue(completionBarrier.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(completionBarrier);

      // Keep one retry-triggering heartbeat after the barrier; subsequent heartbeats can still be
      // coalesced behind it to bound the pending queue.
      final PipeRealtimeEvent coalescedHeartbeat =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(dataRegion1, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(coalescedHeartbeat.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(coalescedHeartbeat);
      Assert.assertFalse(coalescedHeartbeat.getEvent().isReleased());

      // Queue a later heartbeat behind the completion barrier while the first TsFile remains in
      // flight.
      Assert.assertSame(firstEvent.getEvent(), extractor.supply());
      final PipeRealtimeEvent heartbeatAfterCompletionBarrier =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(dataRegion1, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(
          heartbeatAfterCompletionBarrier.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(heartbeatAfterCompletionBarrier);

      Assert.assertSame(heartbeat.getEvent(), extractor.supply());
      Assert.assertSame(coalescedHeartbeat.getEvent(), extractor.supply());
      Assert.assertSame(heartbeatAfterCompletionBarrier.getEvent(), extractor.supply());
      Assert.assertNull(extractor.supply());
      Assert.assertFalse(secondEvent.getEvent().isReleased());
      Assert.assertFalse(completionBarrier.getEvent().isReleased());
      Assert.assertFalse(heartbeatAfterCompletionBarrier.getEvent().isReleased());

      commitSuppliedEvent(heartbeat.getEvent(), commitManager);
      commitSuppliedEvent(heartbeatAfterCompletionBarrier.getEvent(), commitManager);
      Assert.assertNull(heartbeatAfterCompletionBarrier.getEvent().getCommitterKey());
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, pipeTaskMeta.getProgressIndex());
      Assert.assertFalse(completionBarrierCommitted.get());

      // A failed retry can retain the file across more than one heartbeat interval.
      final PipeRealtimeEvent retryHeartbeat =
          bindToTestPipe(
              PipeRealtimeEventFactory.createRealtimeEvent(dataRegion1, false),
              extractor,
              pipeTaskMeta);
      Assert.assertTrue(retryHeartbeat.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(retryHeartbeat);
      Assert.assertSame(retryHeartbeat.getEvent(), extractor.supply());
      commitSuppliedEvent(retryHeartbeat.getEvent(), commitManager);
      Assert.assertNull(extractor.supply());
      Assert.assertFalse(firstEvent.getEvent().isReleased());
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, pipeTaskMeta.getProgressIndex());
      Assert.assertFalse(completionBarrierCommitted.get());

      // Successful retry must release the ordering gate through commit, rather than discard.
      commitSuppliedEvent(firstEvent.getEvent(), commitManager);
      Assert.assertEquals(firstProgressIndex, pipeTaskMeta.getProgressIndex());
      Assert.assertSame(secondEvent.getEvent(), extractor.supply());
      Assert.assertNull(extractor.supply());
      Assert.assertFalse(completionBarrier.getEvent().isReleased());
      Assert.assertFalse(completionBarrierCommitted.get());
      commitSuppliedEvent(secondEvent.getEvent(), commitManager);
      Assert.assertEquals(secondProgressIndex, pipeTaskMeta.getProgressIndex());
      Assert.assertSame(completionBarrier.getEvent(), extractor.supply());
      Assert.assertFalse(completionBarrierCommitted.get());
      commitSuppliedEvent(completionBarrier.getEvent(), commitManager);
      Assert.assertTrue(completionBarrierCommitted.get());
      Assert.assertEquals(secondProgressIndex, pipeTaskMeta.getProgressIndex());
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceRegionLevelDowngradingFollowsQueryPriority() throws Exception {
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        createTsFileSourceForTest(
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, pipeTaskMeta)) {
      final TsFileResource[] resources = {
        createTsFileResource(dataRegion1, "300-10-0-0.tsfile"),
        createTsFileResource(dataRegion1, "150-2-0-0.tsfile"),
        createTsFileResource(dataRegion1, "200-2-0-0.tsfile"),
        createTsFileResource(dataRegion1, "1", "200-2-0-0.tsfile"),
        createTsFileResource(dataRegion1, "200-2-1-0.tsfile"),
        createTsFileResource(dataRegion1, "100-3-0-0.tsfile")
      };
      final PipeRealtimeEvent[] events = new PipeRealtimeEvent[resources.length];
      // Reverse arrival order: seq/unseq, version, timestamp, compaction version and directory
      // must all use the same ordering as Hybrid source, including loaded files.
      for (int i = resources.length - 1; i >= 0; --i) {
        resources[i].setSeq(i == 0);
        events[i] = extractTsFileForTest(extractor, pipeTaskMeta, resources[i], i == 5);
      }
      for (final PipeRealtimeEvent event : events) {
        final Event suppliedEvent = extractor.supply();
        Assert.assertSame(event.getEvent(), suppliedEvent);
        Assert.assertNull(extractor.supply());
        commitSuppliedEvent(suppliedEvent, commitManager);
      }
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceRegionLevelDowngradingWaitsForGeneratedTablets() throws Exception {
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        createTsFileSourceForTest(
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, pipeTaskMeta)) {
      extractTsFileForTest(
          extractor, pipeTaskMeta, createTsFileResource(dataRegion1, "123-1-0-0.tsfile"), false);
      final PipeRealtimeEvent progressEvent = createProgressReportRealtimeEvent();
      Assert.assertTrue(progressEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(progressEvent);
      final PipeRealtimeEvent secondEvent =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "123-2-0-0.tsfile"),
              false);

      final PipeTsFileInsertionEvent firstTsFile = (PipeTsFileInsertionEvent) extractor.supply();
      firstTsFile.markGeneratedTabletInsertionEventsParsingStarted();
      Assert.assertNull(firstTsFile.getCommitterKey());
      Assert.assertTrue(firstTsFile.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
      // Releasing the original event must not release the gate while generation is still open.
      Assert.assertNull(extractor.supply());
      final PipeRawTabletInsertionEvent firstTablet =
          createGeneratedTabletEvent(firstTsFile, pipeTaskMeta, "first", false);
      final PipeRawTabletInsertionEvent secondTablet =
          createGeneratedTabletEvent(firstTsFile, pipeTaskMeta, "second");
      firstTsFile.registerGeneratedTabletInsertionEvent(firstTablet);
      firstTsFile.registerGeneratedTabletInsertionEvent(secondTablet);
      Assert.assertTrue(firstTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertTrue(secondTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      commitSuppliedEvent(firstTablet, commitManager);
      Assert.assertNull(extractor.supply());
      commitSuppliedEvent(secondTablet, commitManager);
      Assert.assertNull(extractor.supply());
      firstTsFile.markGeneratedTabletInsertionEventsParsingCompleted();

      final Event secondTsFile = extractor.supply();
      Assert.assertSame(secondEvent.getEvent(), secondTsFile);
      Assert.assertNull(extractor.supply());
      commitSuppliedEvent(secondTsFile, commitManager);
      Assert.assertSame(progressEvent.getEvent(), extractor.supply());
      releaseSuppliedEvent(progressEvent.getEvent());
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceReleasesSplitTableFileAfterTabletCommit() throws Exception {
    verifySplitTableFileCompletion(false);
  }

  @Test
  public void testTsFileSourceReleasesSplitTableFileAfterOriginalRelease() throws Exception {
    verifySplitTableFileCompletion(true);
  }

  private void verifySplitTableFileCompletion(final boolean commitTabletBeforeOriginalRelease)
      throws Exception {
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final PipeRealtimeEvent[] events = new PipeRealtimeEvent[2];
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        new PipeRealtimeDataRegionTsFileSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              Map.of(
                  PipeSourceConstant.SOURCE_CAPTURE_TABLE_KEY, "true",
                  PipeSourceConstant.SOURCE_TABLE_NAME_KEY, "t0",
                  PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, "true"));
      extractor.validate(new PipeParameterValidator(parameters));
      extractor.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(
                  TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta)));
      for (int i = 0; i < events.length; i++) {
        events[i] =
            PipeRealtimeEventFactory.createRealtimeEvent(
                    true,
                    "table_db",
                    createTableTsFileResource("126-" + (i + 1) + "-0-0.tsfile"),
                    false)
                .shallowCopySelfAndBindPipeTaskMetaForProgressReport(
                    TEST_PIPE_NAME,
                    TEST_PIPE_CREATION_TIME,
                    pipeTaskMeta,
                    extractor.getTreePattern(),
                    extractor.getDataTablePattern(),
                    "0",
                    "root",
                    "localhost",
                    true,
                    Long.MIN_VALUE,
                    Long.MAX_VALUE);
        Assert.assertTrue(events[i].increaseReferenceCount(TEST_REFERENCE_HOLDER));
        extractor.extract(events[i]);
      }

      final PipeTsFileInsertionEvent firstTsFile = (PipeTsFileInsertionEvent) extractor.supply();
      final PipeEventCollector collector =
          new PipeEventCollector(
              pendingQueue,
              TEST_PIPE_CREATION_TIME,
              dataRegion1,
              extractor.getSourceId(),
              false,
              false,
              false);
      collector.collect(firstTsFile);
      Assert.assertFalse(collector.hasNoGeneratedEvent());
      Assert.assertFalse(collector.isFailedToIncreaseReferenceCount());
      Assert.assertNull(firstTsFile.getCommitterKey());
      Assert.assertEquals(1, pendingQueue.size());
      final Event generatedTablet = pendingQueue.directPoll();
      Assert.assertTrue(generatedTablet instanceof PipeRawTabletInsertionEvent);
      Assert.assertNotNull(((EnrichedEvent) generatedTablet).getCommitterKey());
      try {
        if (commitTabletBeforeOriginalRelease) {
          Assert.assertTrue(
              ((EnrichedEvent) generatedTablet)
                  .decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
          Assert.assertNull(extractor.supply());
        }

        // Mirror the processor: only the generated tablet enters the commit queue.
        Assert.assertTrue(firstTsFile.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
        if (!commitTabletBeforeOriginalRelease) {
          Assert.assertNull(extractor.supply());
          Assert.assertTrue(
              ((EnrichedEvent) generatedTablet)
                  .decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
        }

        final Event secondTsFile = extractor.supply();
        Assert.assertSame(events[1].getEvent(), secondTsFile);
        releaseSuppliedEvent(secondTsFile);
      } finally {
        ((EnrichedEvent) generatedTablet).clearReferenceCount(TEST_REFERENCE_HOLDER);
      }
    } finally {
      pendingQueue.discardAllEvents();
      for (final PipeRealtimeEvent event : events) {
        if (event != null) {
          event.clearReferenceCount(TEST_REFERENCE_HOLDER);
        }
      }
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceWaitsForProcessedTabletCommits() throws Exception {
    verifyProcessedTabletCompletion(false, false);
  }

  @Test
  public void testTsFileSourceWaitsForDiscardedProcessedTablets() throws Exception {
    verifyProcessedTabletCompletion(true, false);
  }

  @Test
  public void testTsFileSourceWaitsForOriginalOrderedCommitAfterProcessedTablets()
      throws Exception {
    verifyProcessedTabletCompletion(true, true);
  }

  private void verifyProcessedTabletCompletion(
      final boolean discardTablets, final boolean originalCommitPending) throws Exception {
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final List<PipeRawTabletInsertionEvent> parsedTablets = new ArrayList<>();
    final List<PipeRawTabletInsertionEvent> generatedTablets = new ArrayList<>();
    final PipeRealtimeEvent[] events = new PipeRealtimeEvent[2];
    final ProgressReportEvent earlierEvent =
        new ProgressReportEvent(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, pipeTaskMeta);
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        createTsFileSourceForTest(
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, pipeTaskMeta)) {
      events[0] =
          extractTsFileForTest(
              extractor, pipeTaskMeta, createTreeTsFileResource("127-1-0-0.tsfile"), false);
      events[1] =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "127-2-0-0.tsfile"),
              false);
      final PipeTsFileInsertionEvent firstTsFile = (PipeTsFileInsertionEvent) extractor.supply();
      final AtomicInteger completionCount = new AtomicInteger();
      firstTsFile.addOnTransferredHook(completionCount::incrementAndGet);
      if (originalCommitPending) {
        Assert.assertTrue(earlierEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
        commitManager.enrichWithCommitterKeyAndCommitId(
            earlierEvent, TEST_PIPE_CREATION_TIME, dataRegion1);
        commitManager.enrichWithCommitterKeyAndCommitId(
            firstTsFile, TEST_PIPE_CREATION_TIME, dataRegion1);
        Assert.assertNotNull(earlierEvent.getCommitterKey());
        Assert.assertNotNull(firstTsFile.getCommitterKey());
      } else {
        Assert.assertNull(firstTsFile.getCommitterKey());
      }
      final PipeEventCollector collector =
          new PipeEventCollector(
              pendingQueue,
              TEST_PIPE_CREATION_TIME,
              dataRegion1,
              extractor.getSourceId(),
              false,
              false,
              false);
      firstTsFile.consumeTabletInsertionEventsWithRetry(
          parsedTablet -> {
            Assert.assertTrue(parsedTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
            parsedTablets.add(parsedTablet);
            // A processor may produce multiple outputs from the same parsed tablet.
            for (int i = 0; i < 2; i++) {
              for (final TabletInsertionEvent processedTablet :
                  parsedTablet.processRowByRow(
                      (row, rowCollector) -> {
                        try {
                          rowCollector.collectRow(row);
                        } catch (final IOException e) {
                          throw new RuntimeException(e);
                        }
                      })) {
                collector.collect(processedTablet);
              }
            }
          },
          TEST_REFERENCE_HOLDER);
      Assert.assertEquals(1, parsedTablets.size());
      Assert.assertEquals(2, pendingQueue.size());
      Assert.assertFalse(collector.isFailedToIncreaseReferenceCount());
      while (!pendingQueue.isEmpty()) {
        final PipeRawTabletInsertionEvent generatedTablet =
            (PipeRawTabletInsertionEvent) pendingQueue.directPoll();
        Assert.assertSame(parsedTablets.get(0), generatedTablet.getSourceEvent());
        Assert.assertNotNull(generatedTablet.getCommitterKey());
        generatedTablets.add(generatedTablet);
      }

      Assert.assertTrue(firstTsFile.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
      Assert.assertTrue(firstTsFile.isReleased());
      Assert.assertEquals(0, completionCount.get());
      Assert.assertNull(extractor.supply());
      for (int i = 0; i < generatedTablets.size(); i++) {
        final PipeRawTabletInsertionEvent generatedTablet = generatedTablets.get(i);
        if (discardTablets) {
          Assert.assertTrue(generatedTablet.clearReferenceCount(TEST_REFERENCE_HOLDER));
        } else {
          Assert.assertTrue(generatedTablet.decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
        }
        Assert.assertFalse(generatedTablet.clearReferenceCount(TEST_REFERENCE_HOLDER));
        if (i == 0 || originalCommitPending) {
          Assert.assertEquals(0, completionCount.get());
          Assert.assertNull(extractor.supply());
        }
      }
      if (originalCommitPending) {
        Assert.assertTrue(earlierEvent.decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
      }
      Assert.assertEquals(1, completionCount.get());
      final Event secondTsFile = extractor.supply();
      Assert.assertSame(events[1].getEvent(), secondTsFile);
      generatedTablets.forEach(tablet -> tablet.clearReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertEquals(1, completionCount.get());
      Assert.assertNull(extractor.supply());
      releaseSuppliedEvent(secondTsFile);
    } finally {
      pendingQueue.discardAllEvents();
      generatedTablets.forEach(tablet -> tablet.clearReferenceCount(TEST_REFERENCE_HOLDER));
      parsedTablets.forEach(tablet -> tablet.clearReferenceCount(TEST_REFERENCE_HOLDER));
      for (final PipeRealtimeEvent event : events) {
        if (event != null) {
          event.clearReferenceCount(TEST_REFERENCE_HOLDER);
        }
      }
      earlierEvent.clearReferenceCount(TEST_REFERENCE_HOLDER);
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceRegionLevelDowngradingCompensatesForDiscardedEvents()
      throws Exception {
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    commitManager.register(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1, "test");
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        createTsFileSourceForTest(
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, pipeTaskMeta)) {
      extractTsFileForTest(
          extractor, pipeTaskMeta, createTsFileResource(dataRegion1, "124-1-0-0.tsfile"), false);
      final PipeRealtimeEvent secondEvent =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "124-2-0-0.tsfile"),
              false);
      final PipeRealtimeEvent thirdEvent =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "124-3-0-0.tsfile"),
              false);

      final PipeTsFileInsertionEvent firstTsFile = (PipeTsFileInsertionEvent) extractor.supply();
      final PipeRawTabletInsertionEvent firstTablet =
          createGeneratedTabletEvent(firstTsFile, pipeTaskMeta, "discarded-first", false);
      final PipeRawTabletInsertionEvent secondTablet =
          createGeneratedTabletEvent(firstTsFile, pipeTaskMeta, "discarded-second");
      firstTsFile.markGeneratedTabletInsertionEventsParsingStarted();
      firstTsFile.registerGeneratedTabletInsertionEvent(firstTablet);
      firstTsFile.registerGeneratedTabletInsertionEvent(secondTablet);
      firstTsFile.markGeneratedTabletInsertionEventsParsingCompleted();
      Assert.assertTrue(firstTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      Assert.assertTrue(secondTablet.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      commitSuppliedEvent(firstTsFile, commitManager);
      firstTablet.clearReferenceCount(TEST_REFERENCE_HOLDER);
      firstTablet.clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertNull(extractor.supply());
      secondTablet.clearReferenceCount(TEST_REFERENCE_HOLDER);

      final Event secondTsFile = extractor.supply();
      Assert.assertSame(secondEvent.getEvent(), secondTsFile);
      secondTablet.clearReferenceCount(TEST_REFERENCE_HOLDER);
      Assert.assertNull(extractor.supply());
      // Direct TsFile discard releases the gate once, without closing the source.
      releaseSuppliedEvent(secondTsFile);
      Assert.assertSame(thirdEvent.getEvent(), extractor.supply());
      releaseSuppliedEvent(thirdEvent.getEvent());
      Assert.assertNull(extractor.supply());
    } finally {
      commitManager.deregister(TEST_PIPE_NAME, TEST_PIPE_CREATION_TIME, dataRegion1);
    }
  }

  @Test
  public void testTsFileSourceRegionLevelDowngradingReleasesBufferedEventsOnClose()
      throws Exception {
    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    try (final PipeRealtimeDataRegionTsFileSource extractor =
        createTsFileSourceForTest(
            PipeSourceConstant.SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY, pipeTaskMeta)) {
      final PipeRealtimeEvent firstEvent =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "125-1-0-0.tsfile"),
              false);
      final PipeRealtimeEvent bufferedFile =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "125-2-0-0.tsfile"),
              false);
      final PipeRealtimeEvent heartbeat =
          PipeRealtimeEventFactory.createRealtimeEvent(dataRegion1, false);
      Assert.assertTrue(heartbeat.increaseReferenceCount(TEST_REFERENCE_HOLDER));
      extractor.extract(heartbeat);
      Assert.assertSame(firstEvent.getEvent(), extractor.supply());
      final PipeRealtimeEvent pendingFile =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "125-3-0-0.tsfile"),
              false);
      extractor.close();
      Assert.assertEquals(0, bufferedFile.getEvent().getReferenceCount());
      Assert.assertEquals(0, pendingFile.getEvent().getReferenceCount());
      Assert.assertEquals(0, heartbeat.getEvent().getReferenceCount());
      releaseSuppliedEvent(firstEvent.getEvent());
      final PipeRealtimeEvent lateFile =
          extractTsFileForTest(
              extractor,
              pipeTaskMeta,
              createTsFileResource(dataRegion1, "125-4-0-0.tsfile"),
              false);
      Assert.assertEquals(0, lateFile.getEvent().getReferenceCount());
      Assert.assertNull(extractor.supply());
    }
  }

  private PipeRealtimeDataRegionTsFileSource createTsFileSourceForTest(
      final String regionLevelDowngradingKey, final PipeTaskMeta pipeTaskMeta) throws Exception {
    return createTsFileSourceForTest(TEST_PIPE_NAME, regionLevelDowngradingKey, pipeTaskMeta);
  }

  private PipeRealtimeDataRegionTsFileSource createTsFileSourceForTest(
      final String pipeName,
      final String regionLevelDowngradingKey,
      final PipeTaskMeta pipeTaskMeta)
      throws Exception {
    final HashMap<String, String> attributes = new HashMap<>();
    attributes.put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern1);
    if (regionLevelDowngradingKey != null) {
      attributes.put(regionLevelDowngradingKey, Boolean.TRUE.toString());
    }
    final PipeParameters parameters = new PipeParameters(attributes);
    final PipeRealtimeDataRegionTsFileSource extractor = new PipeRealtimeDataRegionTsFileSource();
    extractor.validate(new PipeParameterValidator(parameters));
    extractor.customize(
        parameters,
        new PipeTaskRuntimeConfiguration(
            new PipeTaskSourceRuntimeEnvironment(
                pipeName, TEST_PIPE_CREATION_TIME, dataRegion1, pipeTaskMeta)));
    return extractor;
  }

  private PipeRealtimeEvent extractTsFileForTest(
      final PipeRealtimeDataRegionSource extractor,
      final PipeTaskMeta pipeTaskMeta,
      final TsFileResource resource,
      final boolean isLoaded) {
    return extractTsFileForTest(extractor, pipeTaskMeta, resource, isLoaded, TEST_PIPE_NAME);
  }

  private PipeRealtimeEvent extractTsFileForTest(
      final PipeRealtimeDataRegionSource extractor,
      final PipeTaskMeta pipeTaskMeta,
      final TsFileResource resource,
      final boolean isLoaded,
      final String pipeName) {
    final PipeRealtimeEvent event =
        bindToTestPipe(
            PipeRealtimeEventFactory.createRealtimeEvent(false, "root.sg", resource, isLoaded),
            extractor,
            pipeTaskMeta,
            pipeName);
    Assert.assertTrue(event.increaseReferenceCount(TEST_REFERENCE_HOLDER));
    extractor.extract(event);
    return event;
  }

  private Future<?> write2DataRegion(
      final int writeNum, final int dataRegionId, final int startNum) {
    final File dataRegionDir =
        new File(tsFileDir.getPath() + File.separator + dataRegionId + File.separator + "0");
    final boolean ignored = dataRegionDir.mkdirs();
    return writeService.submit(
        () -> {
          for (int i = startNum; i < startNum + writeNum; ++i) {
            final File tsFile = new File(dataRegionDir, String.format("%s-%s-0-0.tsfile", i, i));
            try {
              final boolean ignored1 = tsFile.createNewFile();
            } catch (final IOException e) {
              e.printStackTrace();
              throw new RuntimeException(e);
            }

            final TsFileResource resource = new TsFileResource(tsFile);
            resource.updateStartTime(
                IDeviceID.Factory.DEFAULT_FACTORY.create(
                    String.join(TsFileConstant.PATH_SEPARATOR, device)),
                0);

            try {
              resource.close();
            } catch (final IOException e) {
              e.printStackTrace();
              throw new RuntimeException(e);
            }

            PipeInsertionDataNodeListener.getInstance()
                .listenToInsertNode(
                    dataRegionId,
                    DATABASE,
                    new InsertRowNode(
                        new PlanNodeId(String.valueOf(i)),
                        new PartialPath(device),
                        false,
                        new String[] {"a"},
                        new TSDataType[] {TSDataType.INT32},
                        0,
                        new Integer[] {1},
                        false),
                    resource);
            PipeInsertionDataNodeListener.getInstance()
                .listenToInsertNode(
                    dataRegionId,
                    DATABASE,
                    new InsertRowNode(
                        new PlanNodeId(String.valueOf(i)),
                        new PartialPath(device),
                        false,
                        new String[] {"b"},
                        new TSDataType[] {TSDataType.INT32},
                        0,
                        new Integer[] {1},
                        false),
                    resource);
            PipeInsertionDataNodeListener.getInstance()
                .listenToTsFile(dataRegionId, DATABASE, resource, false);
          }
        });
  }

  private Future<?> listen(
      final PipeRealtimeDataRegionSource extractor,
      final Function<Event, Integer> weight,
      final int expectNum) {
    return listenerService.submit(
        () -> {
          int eventNum = 0;
          try {
            while (alive.get() && eventNum < expectNum) {
              Event event;
              try {
                event = extractor.supply();
              } catch (final Exception e) {
                throw new RuntimeException(e);
              }
              if (event != null) {
                eventNum += weight.apply(event);
              }
            }
          } finally {
            Assert.assertEquals(expectNum, eventNum);
          }
        });
  }

  private TsFileResource createTsFileResource(final int dataRegionId, final String fileName)
      throws IOException {
    return createTsFileResource(dataRegionId, "0", fileName);
  }

  private TsFileResource createTreeTsFileResource(final String fileName) throws Exception {
    final File dataRegionDir = new File(tsFileDir, dataRegion1 + File.separator + "0");
    Assert.assertTrue(dataRegionDir.mkdirs() || dataRegionDir.isDirectory());
    final File tsFile = new File(dataRegionDir, fileName);
    final Tablet tablet =
        new Tablet(
            "root.sg.d",
            Collections.singletonList(new MeasurementSchema("s0", TSDataType.INT64)),
            1);
    tablet.addTimestamp(0, 1);
    tablet.addValue(0, 0, 1L);
    try (final TsFileWriter writer = new TsFileWriter(tsFile)) {
      writer.registerTimeseries(new PartialPath("root.sg.d"), tablet.getSchemas());
      writer.writeTree(tablet);
    }
    final TsFileResource resource = new TsFileResource(tsFile);
    final IDeviceID deviceId = IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d");
    resource.updateStartTime(deviceId, 1);
    resource.updateEndTime(deviceId, 1);
    resource.close();
    return resource;
  }

  private TsFileResource createTableTsFileResource(final String fileName) throws Exception {
    final File dataRegionDir = new File(tsFileDir, dataRegion1 + File.separator + "0");
    Assert.assertTrue(dataRegionDir.mkdirs() || dataRegionDir.isDirectory());
    final File tsFile = new File(dataRegionDir, fileName);
    final List<ColumnCategory> categories = List.of(ColumnCategory.TAG, ColumnCategory.FIELD);
    try (final TsFileWriter writer = new TsFileWriter(tsFile)) {
      writer.registerTableSchema(
          new TableSchema(
              "t0",
              List.of(
                  new MeasurementSchema("device_id", TSDataType.STRING),
                  new MeasurementSchema("s0", TSDataType.INT64)),
              categories));
      final Tablet tablet =
          new Tablet(
              "t0",
              List.of("device_id", "s0"),
              List.of(TSDataType.STRING, TSDataType.INT64),
              categories,
              1);
      tablet.addTimestamp(0, 1);
      tablet.addValue(0, 0, "d0");
      tablet.addValue(0, 1, 1L);
      writer.writeTable(tablet);
    }
    final TsFileResource resource = new TsFileResource(tsFile);
    final IDeviceID deviceId = IDeviceID.Factory.DEFAULT_FACTORY.create(new String[] {"t0", "d0"});
    resource.updateStartTime(deviceId, 1);
    resource.updateEndTime(deviceId, 1);
    resource.close();
    return resource;
  }

  private TsFileResource createTsFileResource(
      final int dataRegionId, final String timePartition, final String fileName)
      throws IOException {
    final File dataRegionDir =
        new File(
            tsFileDir.getPath() + File.separator + dataRegionId + File.separator + timePartition);
    Assert.assertTrue(dataRegionDir.mkdirs() || dataRegionDir.isDirectory());

    final File tsFile = new File(dataRegionDir, fileName);
    Assert.assertTrue(tsFile.createNewFile());

    final TsFileResource resource = new TsFileResource(tsFile);
    resource.updateStartTime(
        IDeviceID.Factory.DEFAULT_FACTORY.create(
            String.join(TsFileConstant.PATH_SEPARATOR, device)),
        0);
    resource.close();
    return resource;
  }

  private InsertRowNode createInsertRowNode(final String planNodeId, final String measurement)
      throws Exception {
    return new InsertRowNode(
        new PlanNodeId(planNodeId),
        new PartialPath(device),
        false,
        new String[] {measurement},
        new TSDataType[] {TSDataType.INT32},
        0,
        new Integer[] {1},
        false);
  }

  private void registerTestPipeMeta() throws Exception {
    final PipeMetaKeeper pipeMetaKeeper = getPipeMetaKeeper();
    pipeMetaKeeper.acquireWriteLock();
    try {
      pipeMetaKeeper.removePipeMeta(TEST_PIPE_NAME);
      pipeMetaKeeper.addPipeMeta(
          new PipeMeta(
                  new PipeStaticMeta(
                      TEST_PIPE_NAME,
                      TEST_PIPE_CREATION_TIME,
                      new HashMap<>(),
                      new HashMap<>(),
                      new HashMap<>()),
                  new PipeRuntimeMeta())
              .deepCopy4TaskAgent());
    } finally {
      pipeMetaKeeper.releaseWriteLock();
    }
  }

  @Test
  public void testProgressReportExtractionReleasesDroppedEvents() {
    final TestRealtimeDataRegionSource source = new TestRealtimeDataRegionSource();

    final PipeRealtimeEvent heartbeatEvent =
        PipeRealtimeEventFactory.createRealtimeEvent(dataRegion1, false);
    heartbeatEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER);
    source.extractHeartbeatForTest(heartbeatEvent);
    Assert.assertEquals(1, heartbeatEvent.getEvent().getReferenceCount());

    final PipeRealtimeEvent progressEvent = createProgressReportRealtimeEvent();
    progressEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER);
    source.extractProgressReportEventForTest(progressEvent);

    Assert.assertEquals(0, heartbeatEvent.getEvent().getReferenceCount());
    Assert.assertEquals(1, progressEvent.getEvent().getReferenceCount());
    Assert.assertEquals(1, source.getEventCount());

    final PipeRealtimeEvent mergedProgressEvent = createProgressReportRealtimeEvent();
    mergedProgressEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER);
    source.extractProgressReportEventForTest(mergedProgressEvent);

    Assert.assertEquals(0, mergedProgressEvent.getEvent().getReferenceCount());
    Assert.assertEquals(1, progressEvent.getEvent().getReferenceCount());
    Assert.assertEquals(1, source.getEventCount());

    final Event queuedEvent = source.pollForTest();
    Assert.assertSame(progressEvent, queuedEvent);
    ((EnrichedEvent) queuedEvent).clearReferenceCount(TEST_REFERENCE_HOLDER);
  }

  private void removeTestPipeMeta() throws Exception {
    final PipeMetaKeeper pipeMetaKeeper = getPipeMetaKeeper();
    pipeMetaKeeper.acquireWriteLock();
    try {
      pipeMetaKeeper.removePipeMeta(TEST_PIPE_NAME);
    } finally {
      pipeMetaKeeper.releaseWriteLock();
    }
  }

  private Boolean getGlobalTsFileEpochDegraded() throws Exception {
    final PipeMeta pipeMeta = getPipeMetaKeeper().getPipeMeta(TEST_PIPE_NAME);
    Assert.assertNotNull(pipeMeta);
    return ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).getGlobalTsFileEpochDegraded();
  }

  private PipeMetaKeeper getPipeMetaKeeper() throws Exception {
    final Field pipeMetaKeeperField = PipeTaskAgent.class.getDeclaredField("pipeMetaKeeper");
    pipeMetaKeeperField.setAccessible(true);
    return (PipeMetaKeeper) pipeMetaKeeperField.get(PipeDataNodeAgent.task());
  }

  private void releaseSuppliedEvent(final Event event) {
    if (event instanceof EnrichedEvent) {
      ((EnrichedEvent) event).clearReferenceCount(TEST_REFERENCE_HOLDER);
    }
  }

  private PipeRealtimeEvent bindToTestPipe(
      final PipeRealtimeEvent event,
      final PipeRealtimeDataRegionSource extractor,
      final PipeTaskMeta pipeTaskMeta) {
    return bindToTestPipe(event, extractor, pipeTaskMeta, TEST_PIPE_NAME);
  }

  private PipeRealtimeEvent bindToTestPipe(
      final PipeRealtimeEvent event,
      final PipeRealtimeDataRegionSource extractor,
      final PipeTaskMeta pipeTaskMeta,
      final String pipeName) {
    return event.shallowCopySelfAndBindPipeTaskMetaForProgressReport(
        pipeName,
        TEST_PIPE_CREATION_TIME,
        pipeTaskMeta,
        extractor.getTreePattern(),
        extractor.getDataTablePattern(),
        String.valueOf(extractor.getUserId()),
        extractor.getUserName(),
        extractor.getCliHostname(),
        extractor.isSkipIfNoPrivileges(),
        extractor.getRealtimeDataExtractionStartTime(),
        extractor.getRealtimeDataExtractionEndTime());
  }

  private void commitSuppliedEvent(final Event event, final PipeEventCommitManager commitManager) {
    final EnrichedEvent enrichedEvent = (EnrichedEvent) event;
    commitManager.enrichWithCommitterKeyAndCommitId(
        enrichedEvent, TEST_PIPE_CREATION_TIME, dataRegion1);
    Assert.assertTrue(enrichedEvent.decreaseReferenceCount(TEST_REFERENCE_HOLDER, true));
  }

  private void commitLastGeneratedTabletEvent(
      final PipeTsFileInsertionEvent tsFileEvent,
      final PipeEventCommitManager commitManager,
      final PipeTaskMeta pipeTaskMeta) {
    tsFileEvent.registerGeneratedTabletInsertionEvent();
    tsFileEvent.markGeneratedTabletInsertionEventsParsingCompleted();
    final PipeRawTabletInsertionEvent generatedTabletEvent =
        createGeneratedTabletEvent(tsFileEvent, pipeTaskMeta, "generated");

    Assert.assertTrue(generatedTabletEvent.increaseReferenceCount(TEST_REFERENCE_HOLDER));
    Assert.assertTrue(tsFileEvent.decreaseReferenceCount(TEST_REFERENCE_HOLDER, false));
    commitSuppliedEvent(generatedTabletEvent, commitManager);
  }

  private PipeRawTabletInsertionEvent createRawTabletEventForTest(
      final String pipeName, final PipeTaskMeta pipeTaskMeta, final TsFileResource sourceResource) {
    final PipeTsFileInsertionEvent sourceTsFileEvent =
        (PipeTsFileInsertionEvent)
            PipeRealtimeEventFactory.createRealtimeEvent(false, DATABASE, sourceResource, false)
                .getEvent();
    final Tablet tablet =
        new Tablet(
            "root.sg.d.guarded-tablet",
            Collections.singletonList(new MeasurementSchema("s", TSDataType.INT32)),
            1);
    return new PipeRawTabletInsertionEvent(
        false,
        DATABASE,
        null,
        null,
        tablet,
        false,
        pipeName,
        TEST_PIPE_CREATION_TIME,
        pipeTaskMeta,
        sourceTsFileEvent,
        true);
  }

  private PipeRawTabletInsertionEvent createGeneratedTabletEvent(
      final PipeTsFileInsertionEvent tsFileEvent,
      final PipeTaskMeta pipeTaskMeta,
      final String deviceId) {
    return createGeneratedTabletEvent(tsFileEvent, pipeTaskMeta, deviceId, true);
  }

  private PipeRawTabletInsertionEvent createGeneratedTabletEvent(
      final PipeTsFileInsertionEvent tsFileEvent,
      final PipeTaskMeta pipeTaskMeta,
      final String deviceId,
      final boolean needToReport) {
    final Tablet tablet =
        new Tablet(
            "root.sg.d." + deviceId,
            Collections.singletonList(new MeasurementSchema("s", TSDataType.INT32)),
            1);
    return new PipeRawTabletInsertionEvent(
        false,
        "root.sg",
        null,
        null,
        tablet,
        false,
        TEST_PIPE_NAME,
        TEST_PIPE_CREATION_TIME,
        pipeTaskMeta,
        tsFileEvent,
        needToReport);
  }

  private int getActiveTsFileEpochCount(final PipeRealtimeDataRegionHybridSource extractor)
      throws Exception {
    final Field activeTsFileEpochsField =
        PipeRealtimeDataRegionHybridSource.class.getDeclaredField("activeTsFileEpochs");
    activeTsFileEpochsField.setAccessible(true);
    return ((Set<?>) activeTsFileEpochsField.get(extractor)).size();
  }

  private int getInFlightTsFileCount(final PipeRealtimeDataRegionHybridSource extractor)
      throws Exception {
    final Field inFlightTsFileCountField =
        PipeRealtimeDataRegionHybridSource.class.getDeclaredField("inFlightTsFileCount");
    inFlightTsFileCountField.setAccessible(true);
    return inFlightTsFileCountField.getInt(extractor);
  }

  private boolean isRegionLevelDowngradingEnabled(
      final PipeRealtimeDataRegionHybridSource extractor) throws Exception {
    final Field isRegionLevelDowngradingEnabledField =
        PipeRealtimeDataRegionHybridSource.class.getDeclaredField(
            "isRegionLevelDowngradingEnabled");
    isRegionLevelDowngradingEnabledField.setAccessible(true);
    return isRegionLevelDowngradingEnabledField.getBoolean(extractor);
  }

  private PipeRealtimeEvent createProgressReportRealtimeEvent() {
    final ProgressReportEvent progressReportEvent = new ProgressReportEvent(null, 0, null);
    progressReportEvent.bindProgressIndex(MinimumProgressIndex.INSTANCE);
    return PipeRealtimeEventFactory.createRealtimeEvent(progressReportEvent);
  }

  private static class TestRealtimeDataRegionSource extends PipeRealtimeDataRegionSource {

    private void extractHeartbeatForTest(final PipeRealtimeEvent event) {
      extractHeartbeat(event);
    }

    private void extractProgressReportEventForTest(final PipeRealtimeEvent event) {
      extractProgressReportEvent(event);
    }

    private Event pollForTest() {
      return pendingQueue.directPoll();
    }

    @Override
    protected void doExtract(final PipeRealtimeEvent event) {
      // Not needed in this reference-counting unit test.
    }

    @Override
    public Event supply() {
      return pendingQueue.directPoll();
    }

    @Override
    public boolean isNeedListenToTsFile() {
      return false;
    }

    @Override
    public boolean isNeedListenToInsertNode() {
      return false;
    }
  }

  private static class NoTsFileRealtimeDataRegionSource extends PipeRealtimeDataRegionSource {

    private final AtomicInteger observedTsFileEventCount = new AtomicInteger(0);

    @Override
    public Event supply() {
      return null;
    }

    @Override
    protected void doExtract(final PipeRealtimeEvent event) {
      if (event.getEvent() instanceof TsFileInsertionEvent) {
        observedTsFileEventCount.incrementAndGet();
      }
      event.decreaseReferenceCount(NoTsFileRealtimeDataRegionSource.class.getName(), false);
    }

    @Override
    public boolean isNeedListenToTsFile() {
      return false;
    }

    @Override
    public boolean isNeedListenToInsertNode() {
      return false;
    }

    private int getObservedTsFileEventCount() {
      return observedTsFileEventCount.get();
    }
  }
}
