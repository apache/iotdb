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

package org.apache.iotdb.pipe.api.customizer.parameter;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

public class PipeParametersTest {

  @Test
  public void keyReducerTest() {
    final PipeParameters parameters = new PipeParameters(new HashMap<>());
    parameters.addAttribute("sink.enabled", "true");

    Assert.assertTrue(parameters.getBoolean("enabled"));

    // Invalid
    parameters.addAttribute("sink.source.value-name", "false");
    parameters.addAttribute("source.sink.value-name", "false");
    Assert.assertNull(parameters.getString("value-name"));
  }

  @Test
  public void valueHiderShouldHideSslKeyStorePassword() {
    Assert.assertEquals(
        "******", PipeParameters.ValueHider.hide("sink.ssl.key-store-pwd", "secret"));
    Assert.assertEquals(
        "******", PipeParameters.ValueHider.hide("connector.ssl.key-store-pwd", "secret"));
    Assert.assertEquals("******", PipeParameters.ValueHider.hide("ssl.key-store-pwd", "secret"));
    Assert.assertEquals(
        "******", PipeParameters.ValueHider.hide("connector.ssl.trust-store-pwd", "secret"));
    Assert.assertEquals("secret", PipeParameters.ValueHider.hide("ssl.key-store-path", "secret"));
  }

  @Test
  public void equivalentAttributeMergesHandleCustomPluginAliases() {
    final Map<String, String> customPluginAttributes =
        Map.of("processor", "custom-processor", "processor.mode", " ON ", "mode", "Off");

    final PipeParameters cloned =
        new PipeParameters(new HashMap<>(customPluginAttributes))
            .addOrReplaceEquivalentAttributesWithClone(
                new PipeParameters(Map.of("processor", "custom-processor")));
    Assert.assertEquals(
        Map.of("processor", "custom-processor", "processor.mode", " ON ", "mode", "Off"),
        cloned.getAttribute());
    Assert.assertEquals(" ON ", cloned.getString("processor.mode"));
    Assert.assertEquals("Off", cloned.getString("mode"));

    final PipeParameters updated =
        new PipeParameters(new HashMap<>(customPluginAttributes))
            .addOrReplaceEquivalentAttributes(new PipeParameters(Map.of("mode", "Updated")));
    Assert.assertEquals(
        Map.of("processor", "custom-processor", "mode", "Updated"), updated.getAttribute());
  }

  @Test
  public void equivalentAttributeMergesNormalizePaddedSourceAliases() {
    final PipeParameters updated =
        new PipeParameters(new HashMap<>(Map.of(" SOURCE.USER-ID ", "old")))
            .addOrReplaceEquivalentAttributes(new PipeParameters(Map.of("source.user-id", "new")));
    Assert.assertEquals(Map.of("source.user-id", "new"), updated.getAttribute());

    final PipeParameters cloned =
        new PipeParameters(new HashMap<>(Map.of(" EXTRACTOR.USER-ID ", "old")))
            .addOrReplaceEquivalentAttributesWithClone(
                new PipeParameters(Map.of("source.user-id", "new")));
    Assert.assertEquals(Map.of("source.user-id", "new"), cloned.getAttribute());
  }

  @Test
  public void equivalentAttributeMergesNormalizePaddedSinkAliases() {
    final PipeParameters updated =
        new PipeParameters(new HashMap<>(Map.of(" CONNECTOR.USER-ID ", "old")))
            .addOrReplaceEquivalentAttributes(new PipeParameters(Map.of("sink.user-id", "new")));
    Assert.assertEquals(Map.of("sink.user-id", "new"), updated.getAttribute());

    final PipeParameters cloned =
        new PipeParameters(new HashMap<>(Map.of(" SINK.USER-ID ", "old")))
            .addOrReplaceEquivalentAttributesWithClone(
                new PipeParameters(Map.of("sink.user-id", "new")));
    Assert.assertEquals(Map.of("sink.user-id", "new"), cloned.getAttribute());
  }

  @Test
  public void cloneMergePreservesCaseSensitiveCustomPluginKeys() {
    final PipeParameters cloned =
        new PipeParameters(Map.of("MyKey", "original", "mykey", "lowercase"))
            .addOrReplaceEquivalentAttributesWithClone(
                new PipeParameters(Map.of("processor", "custom-processor")));

    Assert.assertEquals("original", cloned.getString("MyKey"));
    Assert.assertEquals("lowercase", cloned.getString("mykey"));
  }

  @Test
  public void inPlaceMergePreservesCaseSensitiveCustomPluginKeys() {
    final PipeParameters updated =
        new PipeParameters(new HashMap<>(Map.of("MyKey", "original", "mykey", "lowercase")))
            .addOrReplaceEquivalentAttributes(new PipeParameters(Map.of("MyKey", "updated")));

    Assert.assertEquals("updated", updated.getString("MyKey"));
    Assert.assertEquals("lowercase", updated.getString("mykey"));
  }
}
