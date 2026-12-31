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

package org.apache.iotdb.commons.pipe.plugin.meta;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.ConfigNodePipePluginMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.DataNodePipePluginMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class PipePluginMetaTest {

  @Test
  public void testConfigNodePipePluginMetaKeeper() {
    ConfigNodePipePluginMetaKeeper keeper = new ConfigNodePipePluginMetaKeeper();
    Assert.assertFalse(keeper.containsJar("test.jar"));
    keeper.addJarNameAndMd5("test.jar", "md5");
    Assert.assertTrue(keeper.jarNameExistsAndMatchesMd5("test.jar", "md5"));

    try {
      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
      keeper.processTakeSnapshot(outputStream);
      keeper.removeJarNameAndMd5IfPossible("test.jar");
      ByteArrayInputStream inputStream = new ByteArrayInputStream(outputStream.toByteArray());
      keeper.processLoadSnapshot(inputStream);
      Assert.assertTrue(keeper.jarNameExistsAndMatchesMd5("test.jar", "md5"));
    } catch (IOException e) {
      Assert.fail();
    }
  }

  @Test
  public void testDataNodePipePluginMetaKeeper() {
    DataNodePipePluginMetaKeeper keeper = new DataNodePipePluginMetaKeeper();
    Assert.assertEquals(
        BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginClass(),
        keeper.getBuiltinPluginClass(BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName()));
  }

  @Test
  public void testRejectPathTraversalInPluginMetadata() {
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> new PipePluginMeta("../plugin", "test.Plugin", false, "test.jar", "md5"));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> new PipePluginMeta("plugin", "test.Plugin", false, "../test.jar", "md5"));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> new PipePluginMeta("plugin", "test.Plugin", false, "..\\test.jar", "md5"));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> new PipePluginMeta("plugin\0", "test.Plugin", false, "test.jar", "md5"));
  }

  @Test
  public void testPipePluginMetaUriSerializationAndLegacyFormat() throws IOException {
    final String uriString = "https://example.com/plugin.jar";
    final PipePluginMeta pipePluginMeta =
        new PipePluginMeta("plugin", "test.Plugin", false, "test.jar", "md5", null, uriString);

    Assert.assertEquals(
        uriString, PipePluginMeta.deserialize(pipePluginMeta.serialize()).getUriString());
    Assert.assertEquals(
        uriString,
        PipePluginMeta.deserializeForShowPipePlugin(pipePluginMeta.serializeForShowPipePlugin())
            .getUriString());

    final ByteArrayOutputStream legacyBytes = new ByteArrayOutputStream();
    try (DataOutputStream outputStream = new DataOutputStream(legacyBytes)) {
      ReadWriteIOUtils.write("legacy", outputStream);
      ReadWriteIOUtils.write("test.Plugin", outputStream);
      ReadWriteIOUtils.write(false, outputStream);
      ReadWriteIOUtils.write("legacy.jar", outputStream);
      ReadWriteIOUtils.write("legacy-md5", outputStream);
    }

    Assert.assertNull(
        PipePluginMeta.deserialize(ByteBuffer.wrap(legacyBytes.toByteArray())).getUriString());

    final ByteArrayOutputStream legacyShowBytes = new ByteArrayOutputStream();
    try (DataOutputStream outputStream = new DataOutputStream(legacyShowBytes)) {
      ReadWriteIOUtils.write("legacy", outputStream);
      ReadWriteIOUtils.write("test.Plugin", outputStream);
      ReadWriteIOUtils.write(false, outputStream);
      ReadWriteIOUtils.write("legacy.jar", outputStream);
      ReadWriteIOUtils.write("legacy-md5", outputStream);
      ReadWriteIOUtils.write((String) null, outputStream);
    }

    final PipePluginMeta legacyShowMeta =
        PipePluginMeta.deserializeForShowPipePlugin(ByteBuffer.wrap(legacyShowBytes.toByteArray()));
    Assert.assertNull(legacyShowMeta.getUriString());
    Assert.assertNull(legacyShowMeta.getPluginLoadingExceptionMessage());
  }
}
