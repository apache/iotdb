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

package org.apache.iotdb.confignode.consensus.request;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class ConfigPhysicalPlanExtensionTest {

  private static final short EXTENSION_PLAN_TYPE = (short) 29999;
  private static final short UNREGISTERED_PLAN_TYPE = (short) 29998;

  @BeforeClass
  public static void registerExtensionPlanType() {
    ConfigPhysicalPlan.registerExtensionPlanType(EXTENSION_PLAN_TYPE, TestExtensionPlan::new);
  }

  @Test
  public void testExtensionPlanRoundTrip() throws IOException {
    final TestExtensionPlan plan = new TestExtensionPlan("payload");
    final ConfigPhysicalPlan deserialized =
        ConfigPhysicalPlan.Factory.create(plan.serializeToByteBuffer());
    Assert.assertTrue(deserialized instanceof TestExtensionPlan);
    Assert.assertEquals("payload", ((TestExtensionPlan) deserialized).getPayload());
  }

  @Test
  public void testBuiltInPlanTypeCannotBeRegistered() {
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> ConfigPhysicalPlan.registerExtensionPlanType((short) 100, TestExtensionPlan::new));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> ConfigPhysicalPlan.registerExtensionPlanType((short) 30000, TestExtensionPlan::new));
  }

  @Test
  public void testDuplicateExtensionPlanTypeIsRejected() {
    Assert.assertThrows(
        IllegalStateException.class,
        () ->
            ConfigPhysicalPlan.registerExtensionPlanType(
                EXTENSION_PLAN_TYPE, TestExtensionPlan::new));
  }

  @Test
  public void testUnregisteredPlanTypeStillFails() {
    final ByteBuffer buffer = ByteBuffer.allocate(2);
    buffer.putShort(UNREGISTERED_PLAN_TYPE);
    buffer.rewind();
    try {
      ConfigPhysicalPlan.Factory.create(buffer);
      Assert.fail("IOException expected for an unregistered plan type");
    } catch (final IOException e) {
      // expected
    }
  }

  private static class TestExtensionPlan extends ConfigPhysicalPlan {

    private String payload;

    TestExtensionPlan() {
      super();
    }

    TestExtensionPlan(final String payload) {
      super();
      this.payload = payload;
    }

    String getPayload() {
      return payload;
    }

    @Override
    protected void serializeImpl(final DataOutputStream stream) throws IOException {
      stream.writeShort(EXTENSION_PLAN_TYPE);
      ReadWriteIOUtils.write(payload, stream);
    }

    @Override
    protected void deserializeImpl(final ByteBuffer buffer) throws IOException {
      payload = ReadWriteIOUtils.readString(buffer);
    }
  }
}
