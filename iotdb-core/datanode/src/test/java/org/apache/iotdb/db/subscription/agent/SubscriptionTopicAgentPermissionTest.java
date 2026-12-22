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

package org.apache.iotdb.db.subscription.agent;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SubscriptionTopicAgentPermissionTest {

  @Test
  public void testReadPermissionPathsUseEffectiveSourceBackdoor() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("path", "root.original.**");
    attributes.put("source.path", "root.effective.**");

    Assert.assertEquals(
        List.of(new PartialPath("root.effective.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(new TopicMeta("topic", 1L, attributes)));
  }
}
