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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.subscription.it.consensus.local;

import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.session.subscription.consumer.tree.SubscriptionTreePullConsumer;

import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class})
public class IoTDBConsensusSubscriptionFuzzyIT extends AbstractSubscriptionConsensusLocalIT {

  private static final int FUZZ_ITERATIONS = 100;
  private static final long TIMESTAMP_STEP = 10_000_000L;
  private static final String SEED_PROPERTY = "iotdb.subscription.fuzzy.seed";

  @Test
  public void testRandomizedWritesAndPolling() throws Exception {
    final long seed = Long.getLong(SEED_PROPERTY, System.nanoTime());
    final Random random = new Random(seed);
    final ConsensusSubscriptionITSupport.TestIdentifiers ids =
        ConsensusSubscriptionITSupport.newIdentifiers("fuzzy_randomized_writes_and_polling");
    SubscriptionTreePullConsumer consumer = null;
    int iteration = -1;

    try {
      ConsensusSubscriptionITSupport.bootstrapDatabase(ids.getDatabase());
      ConsensusSubscriptionITSupport.createConsensusTopic(
          ids.getTopic(), ids.getDatabase() + ".**");

      consumer =
          ConsensusSubscriptionITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      final Set<String> allExpectedRowKeys = new LinkedHashSet<>();
      final Set<String> allConsumedRowKeys = new LinkedHashSet<>();

      for (iteration = 0; iteration < FUZZ_ITERATIONS; iteration++) {
        final List<String> availableDevices = new ArrayList<>(Arrays.asList("d0", "d1", "d2"));
        Collections.shuffle(availableDevices, random);
        final List<String> devices =
            new ArrayList<>(
                availableDevices.subList(0, 1 + random.nextInt(availableDevices.size())));
        final int rowsPerDevice = 1 + random.nextInt(5);
        final long startTimestamp = iteration * TIMESTAMP_STEP + random.nextInt(100_000);
        final boolean flush = random.nextBoolean();

        final Set<String> expectedRowKeys =
            ConsensusSubscriptionITSupport.insertRows(
                ids.getDatabase(), devices, startTimestamp, rowsPerDevice, flush);
        Assert.assertTrue(
            "Generated row keys overlap with an earlier iteration, seed=" + seed,
            Collections.disjoint(allExpectedRowKeys, expectedRowKeys));
        allExpectedRowKeys.addAll(expectedRowKeys);

        final Duration pollTimeout = Duration.ofMillis(50 + random.nextInt(100));
        final ConsensusSubscriptionITSupport.ConsumedRecords consumed =
            ConsensusSubscriptionITSupport.pollAndCommitUntilAtLeast(
                consumer, expectedRowKeys.size(), 60, pollTimeout);
        ConsensusSubscriptionITSupport.assertExactRowKeys(expectedRowKeys, consumed);
        allConsumedRowKeys.addAll(consumed.getRowKeys());
      }

      Assert.assertEquals(allExpectedRowKeys, allConsumedRowKeys);
    } catch (final Exception | AssertionError failure) {
      final String failureLocation =
          iteration < 0
              ? "setup"
              : iteration >= FUZZ_ITERATIONS
                  ? "final verification"
                  : "iteration " + (iteration + 1);
      throw new AssertionError(
          "Randomized subscription delivery failed at " + failureLocation + " with seed " + seed,
          failure);
    } finally {
      ConsensusSubscriptionITSupport.cleanup(consumer, ids.getTopic(), ids.getDatabase());
    }
  }
}
