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

package org.apache.iotdb.commons.queryengine.plan.planner.plan.node;

import org.apache.iotdb.commons.i18n.QueryMessages;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

public class PlanNodeTypeExtensionTest {

  private static final short EXTENSION_TYPE = (short) 30001;
  private static final short ANOTHER_EXTENSION_TYPE = (short) 30002;

  @Before
  public void setUp() {
    PlanNodeType.clearExtensionNodeTypes();
  }

  @After
  public void tearDown() {
    PlanNodeType.clearExtensionNodeTypes();
  }

  @Test
  public void testRegisterAndDeserializeExtensionNodeType() {
    PlanNode expected = mock(PlanNode.class);
    PlanNodeType.registerExtensionNodeType(
        EXTENSION_TYPE,
        new IPlanNodeExtensionDeserializer() {
          @Override
          public PlanNode deserializeFromWAL(ByteBuffer buffer) {
            throw new UnsupportedOperationException("unexpected WAL buffer call");
          }

          @Override
          public PlanNode deserializeFromWAL(java.io.DataInputStream stream) {
            throw new UnsupportedOperationException("unexpected WAL stream call");
          }

          @Override
          public PlanNode deserialize(ByteBuffer buffer) {
            return buffer.getInt() == 42 ? expected : null;
          }
        });
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    buffer.putInt(42);
    buffer.flip();

    PlanNode actual = CommonPlanNodeDeserializer.INSTANCE.deserialize(buffer, EXTENSION_TYPE);

    assertSame(expected, actual);
    assertEquals(0, buffer.remaining());
  }

  @Test
  public void testRejectBuiltInNodeType() {
    IPlanNodeExtensionDeserializer deserializer = mock(IPlanNodeExtensionDeserializer.class);

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> PlanNodeType.registerExtensionNodeType((short) 2010, deserializer));

    assertEquals(
        String.format(
            QueryMessages
                .EXCEPTION_PLAN_NODE_TYPE_ID_ARG_IS_RESERVED_BY_BUILT_IN_NODE_TYPES_A736D4EC,
            (short) 2010),
        exception.getMessage());
    assertNull(PlanNodeType.getExtensionDeserializer((short) 2010));
  }

  @Test
  public void testRejectDuplicateRegistration() {
    PlanNodeType.registerExtensionNodeType(
        EXTENSION_TYPE, mock(IPlanNodeExtensionDeserializer.class));

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                PlanNodeType.registerExtensionNodeType(
                    EXTENSION_TYPE, mock(IPlanNodeExtensionDeserializer.class)));

    assertEquals(
        String.format(
            QueryMessages.EXCEPTION_PLAN_NODE_TYPE_ID_ARG_IS_ALREADY_REGISTERED_2C6B2D77,
            EXTENSION_TYPE),
        exception.getMessage());
  }

  @Test
  public void testUnknownNodeTypeStillRejected() {
    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    buffer.putInt(1);
    buffer.flip();

    assertThrows(
        IllegalArgumentException.class,
        () -> CommonPlanNodeDeserializer.INSTANCE.deserialize(buffer, ANOTHER_EXTENSION_TYPE));
    assertNull(PlanNodeType.getExtensionDeserializer(ANOTHER_EXTENSION_TYPE));
  }

  @Test
  public void testExtensionDeserializerReadsStreamPayload() throws IOException {
    PlanNode expected = mock(PlanNode.class);
    AtomicReference<PlanNode> result = new AtomicReference<>();
    PlanNodeType.registerExtensionNodeType(
        EXTENSION_TYPE,
        new IPlanNodeExtensionDeserializer() {
          @Override
          public PlanNode deserializeFromWAL(java.io.DataInputStream stream) throws IOException {
            assertEquals(7, stream.readInt());
            return expected;
          }

          @Override
          public PlanNode deserializeFromWAL(ByteBuffer buffer) {
            throw new UnsupportedOperationException("unexpected WAL buffer call");
          }

          @Override
          public PlanNode deserialize(ByteBuffer buffer) {
            throw new UnsupportedOperationException("unexpected buffer call");
          }
        });
    java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      output.writeInt(7);
    }

    PlanNode actual =
        PlanNodeType.getExtensionDeserializer(EXTENSION_TYPE)
            .deserializeFromWAL(
                new java.io.DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    result.set(actual);

    assertSame(expected, result.get());
  }
}
