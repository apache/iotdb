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

package org.apache.iotdb.db.pipe.agent.plugin;

import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;
import org.apache.iotdb.commons.pipe.agent.plugin.service.PipePluginClassLoaderManager;
import org.apache.iotdb.commons.pipe.agent.plugin.service.PipePluginExecutableManager;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.sync.IoTDBDataRegionSyncSink;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

public class PipeDataNodePluginAgentTest {
  private static final String TMP_LIB_ROOT_DIR = "PipePluginAgentTest_libroot";
  private static final String TMP_TEMP_LIB_ROOT_DIR = "PipePluginAgentTest_temporarylibroot";
  private static final PipePluginMeta PIPE_PLUGIN_META =
      new PipePluginMeta(
          "PLUGIN-NAME",
          "org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource",
          false,
          "IoTDBDataRegionSource.jar",
          "md5");

  @Before
  public void before() {
    try {
      PipePluginExecutableManager.setupAndGetInstance(TMP_LIB_ROOT_DIR, TMP_TEMP_LIB_ROOT_DIR);
      PipePluginClassLoaderManager.setupAndGetInstance(TMP_LIB_ROOT_DIR);
      String pluginPath =
          PipePluginExecutableManager.getInstance()
              .getPluginsDirPath(PIPE_PLUGIN_META.getPluginName());
      Files.createDirectories(Paths.get(pluginPath));
    } catch (IOException e) {
      Assert.fail();
    }
  }

  @After
  public void after() {
    try {
      String pluginPath =
          PipePluginExecutableManager.getInstance()
              .getPluginsDirPath(PIPE_PLUGIN_META.getPluginName());
      EnvironmentUtils.cleanDir(pluginPath);
      EnvironmentUtils.cleanDir(PipePluginExecutableManager.getInstance().getInstallDir());
      EnvironmentUtils.cleanDir(TMP_TEMP_LIB_ROOT_DIR);
      EnvironmentUtils.cleanDir(TMP_LIB_ROOT_DIR);
    } catch (IOException e) {
      Assert.fail();
    }
  }

  @Test
  public void testPipePluginAgent() {
    PipeDataNodePluginAgent agent = new PipeDataNodePluginAgent();

    try {
      agent.register(PIPE_PLUGIN_META, null);
      agent.deregister(PIPE_PLUGIN_META.getPluginName(), true);
    } catch (Exception e) {
      Assert.fail();
    }
    Assert.assertEquals(
        IoTDBDataRegionSource.class,
        agent
            .dataRegion()
            .reflectSource(
                new PipeParameters(
                    new HashMap<String, String>() {
                      {
                        put(
                            PipeSourceConstant.EXTRACTOR_KEY,
                            BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName());
                      }
                    }))
            .getClass());
    Assert.assertEquals(
        BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginClass(),
        agent
            .dataRegion()
            .reflectProcessor(
                new PipeParameters(
                    new HashMap<String, String>() {
                      {
                        put(
                            PipeProcessorConstant.PROCESSOR_KEY,
                            BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName());
                      }
                    }))
            .getClass());
    Assert.assertEquals(
        IoTDBDataRegionAsyncSink.class,
        agent
            .dataRegion()
            .reflectSink(
                new PipeParameters(
                    new HashMap<String, String>() {
                      {
                        put(
                            PipeSinkConstant.CONNECTOR_KEY,
                            BuiltinPipePlugin.IOTDB_THRIFT_CONNECTOR.getPipePluginName());
                      }
                    }))
            .getClass());
    Assert.assertEquals(
        IoTDBDataRegionAsyncSink.class,
        agent.dataRegion().reflectSink(new PipeParameters(new HashMap<>())).getClass());
    Assert.assertEquals(
        IoTDBDataRegionSyncSink.class,
        agent
            .dataRegion()
            .reflectSink(
                new PipeParameters(
                    new HashMap<String, String>() {
                      {
                        put(PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, "true");
                      }
                    }))
            .getClass());
  }

  @Test
  public void testBuiltinAndCustomParametersAreNormalized() {
    final PipeParameters builtinSourceParameters =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(" SOURCE ", " IOTDB-EXTRACTOR ");
                put(" Source.Path ", " Root.SG.** ");
                put(" Source.Mode ", " QUERY ");
                put(" Source.Custom.Option ", " Mixed Value ");
              }
            });
    final PipeParameters normalizedSourceParameters =
        PipePluginAgent.normalizeSourceParameters(builtinSourceParameters);

    Assert.assertEquals("iotdb-extractor", normalizedSourceParameters.getString("source"));
    Assert.assertEquals(" Root.SG.** ", normalizedSourceParameters.getString("source.path"));
    Assert.assertEquals("query", normalizedSourceParameters.getString("source.mode"));
    Assert.assertEquals("mixed value", normalizedSourceParameters.getString("source.custom.option"));

    final PipeParameters customSourceParameters =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(" SOURCE ", " CUSTOM-PLUGIN ");
                put(" Custom.Option ", " Mixed Value ");
              }
            });
    final PipeParameters normalizedCustomSourceParameters =
        PipePluginAgent.normalizeSourceParameters(customSourceParameters);

    Assert.assertEquals(
        " CUSTOM-PLUGIN ", normalizedCustomSourceParameters.getAttribute().get(" SOURCE "));
    Assert.assertEquals(
        " Mixed Value ", normalizedCustomSourceParameters.getAttribute().get(" Custom.Option "));
  }

  @Test
  public void testNormalizeLegacyStaticMetaParameters() {
    final PipeStaticMeta pipeStaticMeta =
        new PipeStaticMeta(
            "pipe",
            1L,
            new HashMap<>(),
            new HashMap<>(),
            new HashMap<>());
    pipeStaticMeta
        .getExtractorParameters()
        .getAttribute()
        .put(" EXTRACTOR ", BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName().toUpperCase());

    Assert.assertEquals(
        BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName(),
        PipePluginAgent.normalizeSourceParameters(pipeStaticMeta.getExtractorParameters())
            .getString("extractor"));
  }
}
