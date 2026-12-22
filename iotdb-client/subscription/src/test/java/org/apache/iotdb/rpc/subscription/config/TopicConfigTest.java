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

package org.apache.iotdb.rpc.subscription.config;

import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class TopicConfigTest {

  @Test
  public void testTrueLooseRangeMapsToAllSourceLooseRanges() {
    final TopicConfig topicConfig =
        new TopicConfig(Collections.singletonMap(TopicConstant.LOOSE_RANGE_KEY, " TRUE "));
    final Map<String, String> sourceAttributes = topicConfig.getAttributesWithSourceLooseRange();

    Assert.assertEquals(
        TopicConstant.LOOSE_RANGE_ALL_VALUE, sourceAttributes.get("history.loose-range"));
    Assert.assertEquals(
        TopicConstant.LOOSE_RANGE_ALL_VALUE, sourceAttributes.get("realtime.loose-range"));
  }

  @Test
  public void testFalseLooseRangeRemainsFalseForAllSourceLooseRanges() {
    final TopicConfig topicConfig =
        new TopicConfig(
            Collections.singletonMap(TopicConstant.LOOSE_RANGE_KEY, Boolean.FALSE.toString()));
    final Map<String, String> sourceAttributes = topicConfig.getAttributesWithSourceLooseRange();

    Assert.assertEquals(Boolean.FALSE.toString(), sourceAttributes.get("history.loose-range"));
    Assert.assertEquals(Boolean.FALSE.toString(), sourceAttributes.get("realtime.loose-range"));
  }

  @Test
  public void testNormalizeBuiltinAttributesAndPreserveExtensionAttributes() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(" PATH ", " Root.SG.** ");
    attributes.put(" START-TIME ", " 100 ");
    attributes.put(" Extension.Option ", " Mixed Value ");

    final TopicConfig topicConfig = new TopicConfig(attributes);

    Assert.assertEquals("Root.SG.**", topicConfig.getAttribute().get(TopicConstant.PATH_KEY));
    Assert.assertEquals("100", topicConfig.getAttribute().get(TopicConstant.START_TIME_KEY));
    Assert.assertEquals(" Mixed Value ", topicConfig.getAttribute().get(" Extension.Option "));
    Assert.assertFalse(topicConfig.getAttribute().containsKey(" PATH "));
  }

  @Test
  public void testNowTimeValuesUseNormalizedBuiltinKeysAndValues() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(" START-TIME ", " NoW ");
    attributes.put("eNd-TiMe", "nOw");
    attributes.put("extension.end-time", " now ");

    TopicProperty.replaceNowTimeValues(attributes, "12345");

    Assert.assertEquals("12345", attributes.get(" START-TIME "));
    Assert.assertEquals("12345", attributes.get("eNd-TiMe"));
    Assert.assertEquals(" now ", attributes.get("extension.end-time"));
  }

  @Test
  public void testPrefixedAttributesAcceptCaseAndWhitespace() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(" Source.Custom.Option ", " Mixed Value ");
    attributes.put(" Processor.Custom.Option ", " Mixed Value ");
    attributes.put(" Sink.Custom.Option ", " Mixed Value ");

    final TopicConfig topicConfig = new TopicConfig(attributes);

    Assert.assertTrue(
        topicConfig.getAttributesWithSourcePrefix().containsKey(" Source.Custom.Option "));
    Assert.assertTrue(
        topicConfig.getAttributesWithProcessorPrefix().containsKey(" Processor.Custom.Option "));
    Assert.assertTrue(
        topicConfig.getAttributesWithSinkPrefix().containsKey(" Sink.Custom.Option "));
  }

  @Test
  public void testDuplicateAttributeDetectionUsesTrimmedCaseInsensitiveKeys() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("path", "root.sg.**");
    attributes.put(" PATH ", "root.other.**");

    Assert.assertEquals("path", TopicProperty.getDuplicateAttributeKey(attributes));
  }

  @Test
  public void testDuplicateAttributeDetectionPreservesExtensionKeys() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("Extension.Option", "first");
    attributes.put(" extension.option ", "second");

    Assert.assertNull(TopicProperty.getDuplicateAttributeKey(attributes));
  }
}
