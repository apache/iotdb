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

package org.apache.iotdb.db.queryengine.plan.planner.plan.node;

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.IPlanNodeExtensionDeserializer;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

public class DataNodePlanNodeDeserializerExtensionTest {

  private static final short EXTENSION_TYPE = (short) 30003;
  private static final short UNKNOWN_TYPE = (short) 30004;

  @Before
  public void setUp() {
    PlanNodeType.clearExtensionNodeTypes();
  }

  @After
  public void tearDown() {
    PlanNodeType.clearExtensionNodeTypes();
  }

  @Test
  public void testDeserializeFromWalStreamDispatchesToExtension() throws IOException {
    PlanNode expected = mock(PlanNode.class);
    PlanNodeType.registerExtensionNodeType(
        EXTENSION_TYPE, deserializer(value -> value == 11 ? expected : null, null));
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      output.writeShort(EXTENSION_TYPE);
      output.writeInt(11);
    }

    try (DataInputStream input =
        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      PlanNode actual = DataNodePlanNodeDeserializer.INSTANCE.deserializeFromWAL(input);
      assertSame(expected, actual);
    }
  }

  @Test
  public void testDeserializeFromWalBufferDispatchesToExtension() {
    PlanNode expected = mock(PlanNode.class);
    PlanNodeType.registerExtensionNodeType(
        EXTENSION_TYPE, deserializer(null, buffer -> buffer.getInt() == 12 ? expected : null));
    ByteBuffer buffer = ByteBuffer.allocate(PlanNodeType.BYTES + Integer.BYTES);
    buffer.putShort(EXTENSION_TYPE);
    buffer.putInt(12);
    buffer.flip();

    PlanNode actual = DataNodePlanNodeDeserializer.INSTANCE.deserializeFromWAL(buffer);

    assertSame(expected, actual);
    assertEquals(0, buffer.remaining());
  }

  @Test
  public void testDeserializeBufferFallsBackToCommonExtensionDispatch() {
    PlanNode expected = mock(PlanNode.class);
    PlanNodeType.registerExtensionNodeType(EXTENSION_TYPE, deserializer(value -> expected, null));
    ByteBuffer buffer = ByteBuffer.allocate(PlanNodeType.BYTES + Integer.BYTES);
    buffer.putShort(EXTENSION_TYPE);
    buffer.putInt(13);
    buffer.flip();

    PlanNode actual = DataNodePlanNodeDeserializer.INSTANCE.deserialize(buffer);

    assertSame(expected, actual);
  }

  @Test
  public void testUnknownTypeStillRejected() {
    ByteBuffer walBuffer = ByteBuffer.allocate(PlanNodeType.BYTES + Integer.BYTES);
    walBuffer.putShort(UNKNOWN_TYPE);
    walBuffer.putInt(1);
    walBuffer.flip();

    IllegalArgumentException walException =
        assertThrows(
            IllegalArgumentException.class,
            () -> DataNodePlanNodeDeserializer.INSTANCE.deserializeFromWAL(walBuffer));
    assertEquals(DataNodeQueryMessages.INVALID_NODE_TYPE + UNKNOWN_TYPE, walException.getMessage());

    ByteBuffer buffer = ByteBuffer.allocate(PlanNodeType.BYTES + Integer.BYTES);
    buffer.putShort(UNKNOWN_TYPE);
    buffer.putInt(1);
    buffer.flip();
    assertThrows(
        IllegalArgumentException.class,
        () -> DataNodePlanNodeDeserializer.INSTANCE.deserialize(buffer));
  }

  private static IPlanNodeExtensionDeserializer deserializer(
      Function<Integer, PlanNode> walStreamResult, Function<ByteBuffer, PlanNode> walBufferResult) {
    return new IPlanNodeExtensionDeserializer() {
      @Override
      public PlanNode deserializeFromWAL(DataInputStream stream) throws IOException {
        return walStreamResult == null ? null : walStreamResult.apply(stream.readInt());
      }

      @Override
      public PlanNode deserializeFromWAL(ByteBuffer buffer) {
        return walBufferResult == null ? null : walBufferResult.apply(buffer);
      }

      @Override
      public PlanNode deserialize(ByteBuffer buffer) {
        return walStreamResult == null ? null : walStreamResult.apply(buffer.getInt());
      }
    };
  }
}
