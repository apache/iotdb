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

package org.apache.iotdb.confignode.persistence.subscription;

import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.CreateTopicPlan;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTopicReq;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

public class SubscriptionInfoTopicValidationTest {

  @Test
  public void testRejectDuplicateTopicAttributeKeysAfterNormalization() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(TopicConstant.PATH_KEY, "root.sg.**");
    attributes.put(" PATH ", "root.other.**");

    try {
      new SubscriptionInfo()
          .validateBeforeCreatingTopic(new TCreateTopicReq("topic").setTopicAttributes(attributes));
      Assert.fail("Expected duplicate topic attributes to be rejected");
    } catch (final SubscriptionException e) {
      Assert.assertEquals(
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_DUPLICATE_TOPIC_ATTRIBUTE_KEY_AFTER_TRIMMING_AND_CASE_NORMALIZATION_ARG_4A81A799,
              TopicConstant.PATH_KEY),
          e.getMessage());
    }
  }

  @Test
  public void testRejectDuplicatePipeAttributeAliases() {
    final String[][] duplicateAttributePairs = {
      {"sink.format", " SINK.FORMAT ", "sink.format"},
      {"connector.format", "sink.format", "sink.format"},
      {"extractor.path", "Source.Path", "source.path"}
    };
    for (final String[] duplicateAttributePair : duplicateAttributePairs) {
      final Map<String, String> attributes =
          Map.of(duplicateAttributePair[0], "first", duplicateAttributePair[1], "second");

      try {
        new SubscriptionInfo()
            .validateBeforeCreatingTopic(
                new TCreateTopicReq("topic").setTopicAttributes(attributes));
        Assert.fail("Expected duplicate pipe attributes to be rejected");
      } catch (final SubscriptionException e) {
        Assert.assertTrue(e.getMessage().contains(duplicateAttributePair[2]));
      }
    }
  }

  @Test
  public void testAcceptSingleTopicAttributeWithWhitespace() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(" PATH ", "root.sg.**");

    Assert.assertTrue(
        new SubscriptionInfo()
            .validateBeforeCreatingTopic(
                new TCreateTopicReq("topic").setTopicAttributes(attributes)));
  }

  @Test
  public void testRejectDropPluginUsedByCaseVariantTopicProcessorAttribute() throws Exception {
    for (final String processorKey : new String[] {"PROCESSOR", " processor "}) {
      final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
      final TopicMeta topicMeta =
          TopicMeta.deserialize(
              new TopicMeta("topic", 1L, Map.of(processorKey, "custom-processor")).serialize());
      subscriptionInfo.createTopic(new CreateTopicPlan(topicMeta));

      try {
        subscriptionInfo.validatePipePluginUsageByTopic("custom-processor");
        Assert.fail("Expected the topic processor plugin to be protected from deletion");
      } catch (final SubscriptionException e) {
        Assert.assertTrue(e.getMessage().contains("custom-processor"));
      }
    }
  }

  @Test
  public void testLegacyDuplicateProcessorSelectorsStillProtectPlugin() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("PROCESSOR", "custom-processor");
    attributes.put(" processor ", "custom-processor");
    attributes.put("processor", "custom-processor");
    final TopicMeta recoveredTopicMeta =
        TopicMeta.deserialize(new TopicMeta("topic", 1L, attributes).serialize());
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    subscriptionInfo.createTopic(new CreateTopicPlan(recoveredTopicMeta));

    try {
      subscriptionInfo.validatePipePluginUsageByTopic("custom-processor");
      Assert.fail("Expected the topic processor plugin to be protected from deletion");
    } catch (final SubscriptionException e) {
      Assert.assertTrue(e.getMessage().contains("custom-processor"));
    }
  }
}
