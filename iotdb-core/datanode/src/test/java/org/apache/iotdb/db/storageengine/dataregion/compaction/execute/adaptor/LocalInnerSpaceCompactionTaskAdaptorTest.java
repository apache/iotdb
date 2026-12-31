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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.adaptor;

import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.PipeDataNodeTaskAgent;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.AbstractCompactionTask.CompactionTaskContext;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InnerCompactionTaskFilesView;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@RunWith(PowerMockRunner.class)
@PrepareForTest(PipeDataNodeAgent.class)
public class LocalInnerSpaceCompactionTaskAdaptorTest {

  @Test
  public void testAdmissionWaitsForConsensusReplication() {
    final PipeDataNodeTaskAgent taskAgent =
        new PipeDataNodeTaskAgent() {
          @Override
          protected boolean isShutdown() {
            return false;
          }
        };
    final int localNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    final String pipeName =
        PipeStaticMeta.CONSENSUS_PIPE_PREFIX
            + "DataRegion[7]_"
            + localNodeId
            + "_"
            + (localNodeId + 1);
    final ConcurrentHashMap<Integer, PipeTaskMeta> taskMetaMap = new ConcurrentHashMap<>();
    taskMetaMap.put(7, new PipeTaskMeta(new SimpleProgressIndex(1, 9), localNodeId));
    final PipeMeta pipeMeta =
        new PipeMeta(
            new PipeStaticMeta(pipeName, 1L, new HashMap<>(), new HashMap<>(), new HashMap<>()),
            new PipeRuntimeMeta(taskMetaMap));
    pipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.RUNNING);
    final PipeMetaKeeper pipeMetaKeeper = Whitebox.getInternalState(taskAgent, "pipeMetaKeeper");
    pipeMetaKeeper.addPipeMeta(pipeMeta);

    PowerMockito.mockStatic(PipeDataNodeAgent.class);
    PowerMockito.when(PipeDataNodeAgent.task()).thenReturn(taskAgent);

    final TsFileManager tsFileManager = new TsFileManager("root.sg", "7", "target/test");
    final CompactionTaskContext taskContext =
        new CompactionTaskContext("root.sg", "7", 0L, null, tsFileManager, null);
    final TsFileResource source = createSourceResource(new SimpleProgressIndex(1, 10));
    final InnerCompactionTaskFilesView filesView =
        new InnerCompactionTaskFilesView(Collections.singletonList(source), false);
    final LocalInnerSpaceCompactionTaskAdaptor adaptor =
        new LocalInnerSpaceCompactionTaskAdaptor(filesView, taskContext);

    Assert.assertFalse(adaptor.isCompactionAdmissionAllowed());
  }

  private TsFileResource createSourceResource(final ProgressIndex progressIndex) {
    final TsFileResource resource = Mockito.mock(TsFileResource.class);
    Mockito.when(resource.getMaxProgressIndex()).thenReturn(progressIndex);
    return resource;
  }
}
