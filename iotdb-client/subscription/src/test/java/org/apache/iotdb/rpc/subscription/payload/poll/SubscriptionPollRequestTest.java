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

package org.apache.iotdb.rpc.subscription.payload.poll;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeCommitResp;

import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Test;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class SubscriptionPollRequestTest {

  @Test
  public void testRoundTripWithProgressByTopic() throws IOException {
    final Map<WriterId, WriterProgress> writerPositions = new LinkedHashMap<>();
    writerPositions.put(new WriterId("1_100", 7), new WriterProgress(1001L, 11L));
    writerPositions.put(new WriterId("1_100", 8), new WriterProgress(999L, 9L));

    final TopicProgress topicProgress =
        new TopicProgress(Collections.singletonMap("1_100", new RegionProgress(writerPositions)));
    final Map<String, TopicProgress> progressByTopic = new LinkedHashMap<>();
    progressByTopic.put("topicA", topicProgress);
    final Map<String, TopicProgress> committedProgressByTopic = new LinkedHashMap<>();
    committedProgressByTopic.put(
        "topicA",
        new TopicProgress(
            Collections.singletonMap(
                "1_100",
                new RegionProgress(
                        Collections.singletonMap(
                            new WriterId("1_100", 7), new WriterProgress(1000L, 10L)))
                    .withSeekEpoch(4L))));

    final SubscriptionPollRequest original =
        new SubscriptionPollRequest(
            SubscriptionPollRequestType.POLL.getType(),
            new PollPayload(Collections.singleton("topicA")),
            1234L,
            4096L,
            progressByTopic,
            committedProgressByTopic);

    final ByteBuffer serialized = SubscriptionPollRequest.serialize(original);
    final SubscriptionPollRequest parsed = SubscriptionPollRequest.deserialize(serialized);

    assertEquals(original.getRequestType(), parsed.getRequestType());
    assertEquals(original.getTimeoutMs(), parsed.getTimeoutMs());
    assertEquals(original.getMaxBytes(), parsed.getMaxBytes());
    assertEquals(original.getPayload(), parsed.getPayload());
    assertEquals(progressByTopic, parsed.getProgressByTopic());
    assertEquals(committedProgressByTopic, parsed.getCommittedProgressByTopic());
    assertEquals(
        4L,
        parsed
            .getCommittedProgressByTopic()
            .get("topicA")
            .getRegionProgress()
            .get("1_100")
            .getSeekEpoch());
    final ByteBuffer legacy = SubscriptionPollRequest.serialize(original);
    legacy.limit(legacy.limit() - Integer.BYTES - Long.BYTES);
    assertEquals(
        RegionProgress.UNKNOWN_SEEK_EPOCH,
        SubscriptionPollRequest.deserialize(legacy)
            .getCommittedProgressByTopic()
            .get("topicA")
            .getRegionProgress()
            .get("1_100")
            .getSeekEpoch());
  }

  @Test
  public void testAckEpochsRetainRegionAndTopicBoundaries() throws IOException {
    final RegionProgress empty = new RegionProgress(Collections.emptyMap());
    final Map<String, RegionProgress> regions = new LinkedHashMap<>();
    regions.put("r2", empty.withSeekEpoch(2L));
    regions.put("r1", empty.withSeekEpoch(1L));
    final Map<String, TopicProgress> checkpoints = new LinkedHashMap<>();
    checkpoints.put("b", new TopicProgress(regions));
    checkpoints.put(
        "a", new TopicProgress(Collections.singletonMap("r1", empty.withSeekEpoch(3L))));
    final PipeSubscribeCommitResp wire =
        PipeSubscribeCommitResp.toTPipeSubscribeResp(
            new TSStatus(200), Collections.emptyList(), checkpoints);
    final Map<String, TopicProgress> result =
        PipeSubscribeCommitResp.fromTPipeSubscribeResp(wire).getCommittedProgressByTopic();
    assertEquals(2L, result.get("b").getRegionProgress().get("r2").getSeekEpoch());
    assertEquals(1L, result.get("b").getRegionProgress().get("r1").getSeekEpoch());
    assertEquals(3L, result.get("a").getRegionProgress().get("r1").getSeekEpoch());
  }

  @Test
  public void testLegacyCheckpointEpochExtensionRemainsReadable() throws IOException {
    final RegionProgress empty = new RegionProgress(Collections.emptyMap());
    final Map<String, RegionProgress> regions = new LinkedHashMap<>();
    regions.put("r1", empty);
    regions.put("r2", empty);
    final Map<String, TopicProgress> checkpoints = new LinkedHashMap<>();
    checkpoints.put("topic", new TopicProgress(regions));

    final ByteBuffer legacy;
    try (final PublicBAOS output = new PublicBAOS();
        final DataOutputStream stream = new DataOutputStream(output)) {
      ReadWriteIOUtils.write(checkpoints.size(), stream);
      ReadWriteIOUtils.write("topic", stream);
      checkpoints.get("topic").serialize(stream);
      ReadWriteIOUtils.write(0x43485054, stream);
      ReadWriteIOUtils.write(7L, stream);
      ReadWriteIOUtils.write(9L, stream);
      legacy = ByteBuffer.wrap(output.getBuf(), 0, output.size());
    }

    final Map<String, TopicProgress> parsed = TopicProgress.deserializeCheckpoints(legacy);
    assertEquals(7L, parsed.get("topic").getRegionProgress().get("r1").getSeekEpoch());
    assertEquals(9L, parsed.get("topic").getRegionProgress().get("r2").getSeekEpoch());
  }
}
