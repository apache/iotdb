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
package org.apache.iotdb.db.storageengine;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;

import com.google.common.collect.Lists;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.List;

@PowerMockIgnore({
  "com.sun.org.apache.xerces.*",
  "javax.xml.*",
  "org.xml.*",
  "javax.management.*",
  "java.util.concurrent.locks.*"
})
@RunWith(PowerMockRunner.class)
@PrepareForTest(StorageEngine.class)
public class StorageEngineTest {

  private StorageEngine storageEngine;

  @Before
  public void setUp() {
    storageEngine = StorageEngine.getInstance();
  }

  @After
  public void after() {
    storageEngine = null;
  }

  @Test
  public void testGetAllDataRegionIds() throws Exception {
    DataRegionId id1 = new DataRegionId(1);
    DataRegion rg1 = PowerMockito.mock(DataRegion.class);
    DataRegion rg2 = PowerMockito.mock(DataRegion.class);
    DataRegionId id2 = new DataRegionId(2);
    PowerMockito.when(rg1.getDataRegionIdString()).thenReturn("1");
    PowerMockito.when(rg2.getDataRegionIdString()).thenReturn("2");
    storageEngine.setDataRegion(id1, rg1);
    storageEngine.setDataRegion(id2, rg2);

    List<DataRegionId> actual = Lists.newArrayList(id1, id2);
    List<DataRegionId> expect = storageEngine.getAllDataRegionIds();

    Assert.assertEquals(expect.size(), actual.size());
    Assert.assertTrue(actual.containsAll(expect));
    rg1.syncDeleteDataFiles();
    rg2.syncDeleteDataFiles();
  }

  @Test
  public void testGetTimePartitionId() {
    long timePartitionInterval = TimePartitionUtils.getTimePartitionInterval();
    Assert.assertEquals(-2, TimePartitionUtils.getTimePartitionId(-timePartitionInterval - 1));
    Assert.assertEquals(-1, TimePartitionUtils.getTimePartitionId(-timePartitionInterval));
    Assert.assertEquals(-1, TimePartitionUtils.getTimePartitionId(-1));
    Assert.assertEquals(0, TimePartitionUtils.getTimePartitionId(0));
    Assert.assertEquals(0, TimePartitionUtils.getTimePartitionId(1));
    Assert.assertEquals(0, TimePartitionUtils.getTimePartitionId(timePartitionInterval / 2));
    Assert.assertEquals(1, TimePartitionUtils.getTimePartitionId(timePartitionInterval * 2 - 1));
    Assert.assertEquals(2, TimePartitionUtils.getTimePartitionId(timePartitionInterval * 2 + 1));
  }

  @Test
  public void testFailedDataRegionBuildCleansUpConstructedRegion() throws Exception {
    final DataRegionId regionId = new DataRegionId(Integer.MAX_VALUE - 100);
    final String databaseName = "root.failed_region_build";
    final DataRegion dataRegion = PowerMockito.mock(DataRegion.class);
    PowerMockito.when(dataRegion.getDatabaseName()).thenReturn(databaseName);
    PowerMockito.when(dataRegion.getDataRegionIdString())
        .thenReturn(String.valueOf(regionId.getId()));
    PowerMockito.whenNew(DataRegion.class).withAnyArguments().thenReturn(dataRegion);

    final WritingMetrics originalWritingMetrics =
        Whitebox.getInternalState(StorageEngine.class, "WRITING_METRICS");
    final WritingMetrics failingWritingMetrics = PowerMockito.mock(WritingMetrics.class);
    Whitebox.setInternalState(StorageEngine.class, "WRITING_METRICS", failingWritingMetrics);
    final IllegalStateException failure = new IllegalStateException("injected metric failure");
    try {
      Mockito.doThrow(failure)
          .when(failingWritingMetrics)
          .createFlushingMemTableStatusMetrics(regionId);
      try {
        storageEngine.createDataRegionAndReportNew(regionId, databaseName);
        Assert.fail("Expected metric registration to fail");
      } catch (IllegalStateException expected) {
        Assert.assertSame(failure, expected);
      }

      Assert.assertNull(storageEngine.getDataRegion(regionId));
      Mockito.verify(dataRegion).markDeleted();
      Mockito.verify(dataRegion).abortCompaction();
      Mockito.verify(dataRegion).closeAllResources();
      Mockito.verify(failingWritingMetrics).removeDataRegionMemoryCostMetrics(regionId);
      Mockito.verify(failingWritingMetrics).removeFlushingMemTableStatusMetrics(regionId);
      Mockito.verify(failingWritingMetrics).removeActiveMemtableCounterMetrics(regionId);
    } finally {
      Whitebox.setInternalState(StorageEngine.class, "WRITING_METRICS", originalWritingMetrics);
    }
  }
}
