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

package org.apache.iotdb.commons.pipe.task;

import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.HybridProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.IoTProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MetaProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.RecoverProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.TimePartitionProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.TimeWindowStateProgressIndex;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkCriticalException;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;

import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class PipeMetaDeSerTest {

  @Test
  public void testPipeStatusTypeCompatibility() {
    Assert.assertEquals((byte) 0, PipeStatus.RUNNING.getType());
    Assert.assertEquals((byte) 1, PipeStatus.STOPPED.getType());
    Assert.assertEquals((byte) 2, PipeStatus.DROPPED.getType());
    Assert.assertEquals((byte) 3, PipeStatus.PRE_DELETE.getType());
  }

  @Test
  public void test() throws IOException {
    final PipeStaticMeta pipeStaticMeta =
        new PipeStaticMeta(
            "pipeName",
            123L,
            new HashMap<String, String>() {
              {
                put("extractor-key", "extractor-value");
              }
            },
            new HashMap<String, String>() {
              {
                put("processor-key-1", "processor-value-1");
                put("processor-key-2", "processor-value-2");
              }
            },
            new HashMap<String, String>() {});
    final ByteBuffer staticByteBuffer = pipeStaticMeta.serialize();
    final PipeStaticMeta pipeStaticMeta1 = PipeStaticMeta.deserialize(staticByteBuffer);
    Assert.assertEquals(pipeStaticMeta, pipeStaticMeta1);

    HybridProgressIndex hybridProgressIndex =
        new HybridProgressIndex(new SimpleProgressIndex(1, 2));
    hybridProgressIndex =
        (HybridProgressIndex)
            hybridProgressIndex.updateToMinimumEqualOrIsAfterProgressIndex(
                new SimpleProgressIndex(2, 4));
    hybridProgressIndex =
        (HybridProgressIndex)
            hybridProgressIndex.updateToMinimumEqualOrIsAfterProgressIndex(
                new IoTProgressIndex(3, 6L));

    final Map<String, Pair<Long, ByteBuffer>> timeSeries2TimestampWindowBufferPairMap =
        new HashMap<>();
    final ByteBuffer buffer;
    try (final PublicBAOS byteArrayOutputStream = new PublicBAOS();
        final DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream)) {
      ReadWriteIOUtils.write("123", outputStream);
      buffer = ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
    }
    timeSeries2TimestampWindowBufferPairMap.put("root.test.a1", new Pair<>(123L, buffer));

    final HybridProgressIndex finalHybridProgressIndex = hybridProgressIndex;
    final PipeRuntimeMeta pipeRuntimeMeta =
        new PipeRuntimeMeta(
            new ConcurrentHashMap<Integer, PipeTaskMeta>() {
              {
                put(123, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 987));
                put(234, new PipeTaskMeta(new IoTProgressIndex(1, 2L), 789));
                put(345, new PipeTaskMeta(new SimpleProgressIndex(3, 4), 789));
                put(456, new PipeTaskMeta(finalHybridProgressIndex, 789));
                put(
                    567,
                    new PipeTaskMeta(
                        new RecoverProgressIndex(1, new SimpleProgressIndex(1, 9)), 123));
                put(
                    678,
                    new PipeTaskMeta(
                        new TimeWindowStateProgressIndex(timeSeries2TimestampWindowBufferPairMap),
                        789));
                put(
                    789,
                    new PipeTaskMeta(
                        new TimePartitionProgressIndex(
                            new HashMap<Long, ProgressIndex>() {
                              {
                                put(0L, new SimpleProgressIndex(0, 1));
                                put(1L, new SimpleProgressIndex(0, 2));
                              }
                            }),
                        789));
                put(Integer.MIN_VALUE, new PipeTaskMeta(new MetaProgressIndex(987), 0));
              }
            });
    ByteBuffer runtimeByteBuffer = pipeRuntimeMeta.serialize();
    PipeRuntimeMeta pipeRuntimeMeta1 = PipeRuntimeMeta.deserialize(runtimeByteBuffer);
    Assert.assertEquals(pipeRuntimeMeta, pipeRuntimeMeta1);

    pipeRuntimeMeta.getStatus().set(PipeStatus.RUNNING);
    pipeRuntimeMeta.setIsStoppedByRuntimeException(false);
    pipeRuntimeMeta.setExceptionsClearTime(123456789L);
    pipeRuntimeMeta
        .getNodeId2PipeRuntimeExceptionMap()
        .put(123, new PipeRuntimeCriticalException("test"));

    runtimeByteBuffer = pipeRuntimeMeta.serialize();
    pipeRuntimeMeta1 = PipeRuntimeMeta.deserialize(runtimeByteBuffer);
    Assert.assertEquals(pipeRuntimeMeta, pipeRuntimeMeta1);

    pipeRuntimeMeta.getStatus().set(PipeStatus.DROPPED);
    pipeRuntimeMeta.setIsStoppedByRuntimeException(true);
    pipeRuntimeMeta.setExceptionsClearTime(0);
    pipeRuntimeMeta
        .getNodeId2PipeRuntimeExceptionMap()
        .put(123, new PipeRuntimeCriticalException("test123"));
    pipeRuntimeMeta
        .getNodeId2PipeRuntimeExceptionMap()
        .put(345, new PipeRuntimeCriticalException("test345"));
    pipeRuntimeMeta
        .getConsensusGroupId2TaskMetaMap()
        .get(456)
        .trackExceptionMessage(new PipeRuntimeSinkCriticalException("test456"));

    runtimeByteBuffer = pipeRuntimeMeta.serialize();
    pipeRuntimeMeta1 = PipeRuntimeMeta.deserialize(runtimeByteBuffer);
    Assert.assertEquals(pipeRuntimeMeta, pipeRuntimeMeta1);

    pipeRuntimeMeta.getStatus().set(PipeStatus.PRE_DELETE);
    runtimeByteBuffer = pipeRuntimeMeta.serialize();
    pipeRuntimeMeta1 = PipeRuntimeMeta.deserialize(runtimeByteBuffer);
    Assert.assertEquals(pipeRuntimeMeta, pipeRuntimeMeta1);

    final PipeMeta pipeMeta = new PipeMeta(pipeStaticMeta, pipeRuntimeMeta);
    final ByteBuffer byteBuffer = pipeMeta.serialize();
    final PipeMeta pipeMeta1 = PipeMeta.deserialize4Coordinator(byteBuffer);
    Assert.assertEquals(pipeMeta, pipeMeta1);
  }

  @Test
  public void testBuiltinParametersAreNormalizedAfterLegacyDeserialization() throws IOException {
    final PipeStaticMeta legacyStaticMeta =
        new PipeStaticMeta("pipe", 1L, new HashMap<>(), new HashMap<>(), new HashMap<>());
    legacyStaticMeta
        .getExtractorParameters()
        .getAttribute()
        .put(" EXTRACTOR ", " IOTDB-EXTRACTOR ");
    legacyStaticMeta
        .getExtractorParameters()
        .getAttribute()
        .put(" Extractor.Path ", " Root.SG.** ");
    legacyStaticMeta
        .getProcessorParameters()
        .getAttribute()
        .put(
            " PROCESSOR ",
            BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName().toUpperCase());
    legacyStaticMeta.getProcessorParameters().getAttribute().put(" Processor.Mode ", " ON ");
    legacyStaticMeta
        .getConnectorParameters()
        .getAttribute()
        .put(
            " CONNECTOR ",
            BuiltinPipePlugin.IOTDB_THRIFT_CONNECTOR.getPipePluginName().toUpperCase());
    legacyStaticMeta.getConnectorParameters().getAttribute().put(" Connector.User ", " ROOT ");
    legacyStaticMeta
        .getConnectorParameters()
        .getAttribute()
        .put(" Connector.Host ", " NODE.EXAMPLE ");
    legacyStaticMeta
        .getConnectorParameters()
        .getAttribute()
        .put(" Connector.Custom.Option ", " Mixed Value ");

    final ByteBuffer serialized = legacyStaticMeta.serialize();
    final PipeStaticMeta fromByteBuffer = PipeStaticMeta.deserialize(serialized.duplicate());
    final byte[] bytes = new byte[serialized.remaining()];
    serialized.get(bytes);
    final PipeStaticMeta fromInputStream =
        PipeStaticMeta.deserialize(new ByteArrayInputStream(bytes));

    for (final PipeStaticMeta deserialized :
        new PipeStaticMeta[] {fromByteBuffer, fromInputStream}) {
      Assert.assertEquals(
          "iotdb-extractor", deserialized.getExtractorParameters().getString("extractor"));
      Assert.assertEquals(
          " Root.SG.** ", deserialized.getExtractorParameters().getString("extractor.path"));
      Assert.assertEquals("on", deserialized.getProcessorParameters().getString("processor.mode"));
      Assert.assertEquals(
          " ROOT ", deserialized.getConnectorParameters().getString("connector.user"));
      Assert.assertEquals(
          " NODE.EXAMPLE ", deserialized.getConnectorParameters().getString("connector.host"));
      Assert.assertEquals(
          "mixed value",
          deserialized.getConnectorParameters().getString("connector.custom.option"));
    }
  }

  @Test
  public void testClearExceptionMessagesBeforeClearTime() {
    final PipeTaskMeta staleTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    staleTaskMeta.trackExceptionMessage(new PipeRuntimeCriticalException("stale", 100L));
    final PipeTaskMeta freshTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    freshTaskMeta.trackExceptionMessage(new PipeRuntimeCriticalException("fresh", 300L));

    final ConcurrentHashMap<Integer, PipeTaskMeta> taskMetaMap = new ConcurrentHashMap<>();
    taskMetaMap.put(1, staleTaskMeta);
    taskMetaMap.put(2, freshTaskMeta);
    final PipeRuntimeMeta runtimeMeta = new PipeRuntimeMeta(taskMetaMap);
    runtimeMeta
        .getNodeId2PipeRuntimeExceptionMap()
        .put(1, new PipeRuntimeCriticalException("stale node", 100L));
    runtimeMeta
        .getNodeId2PipeRuntimeExceptionMap()
        .put(2, new PipeRuntimeCriticalException("fresh node", 300L));

    runtimeMeta.clearExceptionMessagesBefore(200L);

    Assert.assertFalse(staleTaskMeta.hasExceptionMessages());
    Assert.assertTrue(freshTaskMeta.hasExceptionMessages());
    Assert.assertFalse(runtimeMeta.getNodeId2PipeRuntimeExceptionMap().containsKey(1));
    Assert.assertTrue(runtimeMeta.getNodeId2PipeRuntimeExceptionMap().containsKey(2));
  }
}
