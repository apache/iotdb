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

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.flush.TsFileFlushPolicy;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndexCacheRecorder;
import org.apache.iotdb.db.storageengine.rescon.disk.TierManager;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.metrics.metricsets.IMetricSet;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;

@PowerMockIgnore({
  "com.sun.org.apache.xerces.*",
  "javax.xml.*",
  "org.xml.*",
  "javax.management.*",
  "com.sun.jndi.*",
  "org.apache.tsfile.*"
})
@RunWith(PowerMockRunner.class)
@PrepareForTest({MetricService.class, StorageEngine.class})
public class DataRegionConstructorCleanupTest {

  @BeforeClass
  public static void setUpClass() throws Exception {
    EnvironmentUtils.envSetUp();
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    EnvironmentUtils.cleanEnv();
  }

  @Test
  public void failedRegionBuildRemovesRecoveredFileMetricsAndTimeIndexCache() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getDataRegionConsensusProtocolClass();
    final int regionId = 9113;
    final String database = "root.failed_data_region_metrics";
    final Path regionDataDir =
        Path.of(
            TierManager.getInstance().getAllLocalSequenceFileFolders().get(0),
            database,
            Integer.toString(regionId));
    final Path partitionDir = regionDataDir.resolve("0");
    final Path tsFile = partitionDir.resolve("0-0-0-0.tsfile");
    final Path regionSystemDir =
        Path.of(config.getSystemDir(), "databases", database, Integer.toString(regionId));
    final FileMetrics fileMetrics = FileMetrics.getInstance();
    final long sequenceFileCountBefore = fileMetrics.getFileCount(true);
    final long unsequenceFileCountBefore = fileMetrics.getFileCount(false);
    final IllegalStateException failure = new IllegalStateException("injected metric failure");
    final DataRegionId dataRegionId = new DataRegionId(regionId);
    final WritingMetrics originalWritingMetrics =
        Whitebox.getInternalState(StorageEngine.class, "WRITING_METRICS");
    final WritingMetrics failingWritingMetrics = Mockito.mock(WritingMetrics.class);

    config.setDataRegionConsensusProtocolClass(ConsensusFactory.SIMPLE_CONSENSUS);
    Files.createDirectories(partitionDir);
    Files.createFile(tsFile);
    new TsFileResource(tsFile.toFile()).serialize();
    Whitebox.setInternalState(StorageEngine.class, "WRITING_METRICS", failingWritingMetrics);
    Mockito.doAnswer(
            invocation -> {
              assertEquals(sequenceFileCountBefore + 1, fileMetrics.getFileCount(true));
              assertTrue(Files.exists(regionSystemDir.resolve("FileTimeIndexCache_0")));
              throw failure;
            })
        .when(failingWritingMetrics)
        .createFlushingMemTableStatusMetrics(dataRegionId);
    try {
      try {
        StorageEngine.getInstance().buildNewDataRegion(database, dataRegionId);
        fail("Expected DataRegion metric registration to fail");
      } catch (IllegalStateException expected) {
        assertSame(failure, expected);
      }

      assertEquals(sequenceFileCountBefore, fileMetrics.getFileCount(true));
      assertEquals(unsequenceFileCountBefore, fileMetrics.getFileCount(false));
      assertFalse(Files.exists(regionSystemDir.resolve("FileTimeIndexCache_0")));
    } finally {
      Whitebox.setInternalState(StorageEngine.class, "WRITING_METRICS", originalWritingMetrics);
      config.setDataRegionConsensusProtocolClass(originalConsensus);
      FileTimeIndexCacheRecorder.getInstance().removeFileTimeIndexCache(regionId);
      fileMetrics.deleteRegion(database, Integer.toString(regionId));
      EnvironmentUtils.recursiveDeleteFolder(regionDataDir.toString());
      EnvironmentUtils.recursiveDeleteFolder(regionSystemDir.toString());
    }
  }

  @Test
  public void failedConstructorRemovesRecoveredTimeIndexCache() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getDataRegionConsensusProtocolClass();
    final int regionId = 9114;
    final String database = "root.failed_data_region_constructor";
    final Path regionDataDir =
        Path.of(
            TierManager.getInstance().getAllLocalSequenceFileFolders().get(0),
            database,
            Integer.toString(regionId));
    final Path partitionDir = regionDataDir.resolve("0");
    final Path tsFile = partitionDir.resolve("0-0-0-0.tsfile");
    final Path regionSystemDir =
        Path.of(config.getSystemDir(), "databases", database, Integer.toString(regionId));
    final FileMetrics fileMetrics = FileMetrics.getInstance();
    final long sequenceFileCountBefore = fileMetrics.getFileCount(true);
    final long unsequenceFileCountBefore = fileMetrics.getFileCount(false);
    final IllegalStateException failure = new IllegalStateException("injected metric failure");
    final MetricService metricService = Mockito.mock(MetricService.class);

    config.setDataRegionConsensusProtocolClass(ConsensusFactory.SIMPLE_CONSENSUS);
    Files.createDirectories(partitionDir);
    Files.createFile(tsFile);
    new TsFileResource(tsFile.toFile()).serialize();
    PowerMockito.mockStatic(MetricService.class);
    PowerMockito.when(MetricService.getInstance()).thenReturn(metricService);
    Mockito.doAnswer(
            invocation -> {
              assertEquals(sequenceFileCountBefore + 1, fileMetrics.getFileCount(true));
              assertTrue(Files.exists(regionSystemDir.resolve("FileTimeIndexCache_0")));
              throw failure;
            })
        .when(metricService)
        .addMetricSet(any(IMetricSet.class));
    try {
      try {
        new DataRegion(
            Path.of(config.getSystemDir(), "databases", database).toString(),
            Integer.toString(regionId),
            new TsFileFlushPolicy.DirectFlushPolicy(),
            database);
        fail("Expected DataRegion metric registration to fail");
      } catch (IllegalStateException expected) {
        assertSame(failure, expected);
      }

      assertEquals(sequenceFileCountBefore, fileMetrics.getFileCount(true));
      assertEquals(unsequenceFileCountBefore, fileMetrics.getFileCount(false));
      assertFalse(Files.exists(regionSystemDir.resolve("FileTimeIndexCache_0")));
    } finally {
      config.setDataRegionConsensusProtocolClass(originalConsensus);
      FileTimeIndexCacheRecorder.getInstance().removeFileTimeIndexCache(regionId);
      fileMetrics.deleteRegion(database, Integer.toString(regionId));
      EnvironmentUtils.recursiveDeleteFolder(regionDataDir.toString());
      EnvironmentUtils.recursiveDeleteFolder(regionSystemDir.toString());
    }
  }
}
