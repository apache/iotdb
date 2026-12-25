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

package org.apache.iotdb.commons.pipe.agent.task.meta;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;

import org.junit.Assert;
import org.junit.Test;

import java.util.Map;

public class PipeStaticMetaTest {

  @Test
  public void testExistingSourceUserIdPreventsCompatibilityEnrichment() {
    for (final String userIdKey :
        new String[] {
          PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
          PipeSourceConstant.SOURCE_IOTDB_USER_ID,
          "user-id",
          " User-ID "
        }) {
      final PipeStaticMeta pipeStaticMeta =
          new PipeStaticMeta("legacy-user-pipe", 1L, Map.of(userIdKey, "1"), Map.of(), Map.of());

      Assert.assertFalse(userIdKey, pipeStaticMeta.mayNeedCompatibleRootUserForIoTDBSource());
    }
  }

  @Test
  public void testExistingSinkUserIdPreventsCompatibilityEnrichment() {
    for (final String userIdKey :
        new String[] {
          PipeSinkConstant.CONNECTOR_IOTDB_USER_ID,
          PipeSinkConstant.SINK_IOTDB_USER_ID,
          "user-id",
          " User-ID "
        }) {
      final PipeStaticMeta pipeStaticMeta =
          new PipeStaticMeta(
              "legacy-user-pipe",
              1L,
              Map.of(),
              Map.of(),
              Map.of(
                  "sink", BuiltinPipePlugin.WRITE_BACK_SINK.getPipePluginName(), userIdKey, "1"));

      Assert.assertFalse(userIdKey, pipeStaticMeta.mayNeedCompatibleRootUserForWriteBackSink());
    }
  }
}
