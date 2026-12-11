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

package org.apache.iotdb.db.pipe.source.dataregion.historical;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResource;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResourceManager;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.Collections;
import java.util.Queue;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@RunWith(PowerMockRunner.class)
@PrepareForTest({DeletionResourceManager.class, StorageEngine.class})
public class PipeHistoricalDataRegionTsFileAndDeletionSourceStartTest {

  @Test
  public void startInitializesPendingQueueSize() {
    final StorageEngine storageEngine = mock(StorageEngine.class);
    final DataRegion dataRegion = mock(DataRegion.class);
    final DeletionResourceManager deletionResourceManager = mock(DeletionResourceManager.class);
    final DeletionResource deletionResource = mock(DeletionResource.class);
    when(storageEngine.isReadyForNonReadWriteFunctions()).thenReturn(true);
    when(storageEngine.getDataRegion(new DataRegionId(1))).thenReturn(dataRegion);
    when(deletionResourceManager.getAllDeletionResources())
        .thenReturn(Collections.singletonList(deletionResource));
    when(deletionResource.getProgressIndex()).thenReturn(new SimpleProgressIndex(0, 1));
    PowerMockito.mockStatic(StorageEngine.class);
    PowerMockito.when(StorageEngine.getInstance()).thenReturn(storageEngine);
    PowerMockito.mockStatic(DeletionResourceManager.class);
    PowerMockito.when(DeletionResourceManager.getInstance(1)).thenReturn(deletionResourceManager);

    final PipeHistoricalDataRegionTsFileAndDeletionSource source =
        new PipeHistoricalDataRegionTsFileAndDeletionSource();
    Whitebox.setInternalState(source, "pipeName", "historical");
    Whitebox.setInternalState(source, "dataRegionId", 1);
    Whitebox.setInternalState(source, "startIndex", new SimpleProgressIndex(0, 0));
    Whitebox.setInternalState(source, "shouldExtractDeletion", true);

    source.start();

    final Queue<?> pendingQueue = Whitebox.getInternalState(source, "pendingQueue");
    assertEquals(1, pendingQueue.size());
    assertEquals(pendingQueue.size(), source.getPendingQueueSize());
  }
}
