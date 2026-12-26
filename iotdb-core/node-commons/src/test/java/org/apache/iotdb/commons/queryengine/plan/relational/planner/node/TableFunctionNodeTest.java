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

package org.apache.iotdb.commons.queryengine.plan.relational.planner.node;

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.udf.api.relational.EmptyTableFunctionHandle;

import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TableFunctionNodeTest {

  @Test
  public void testSerializationRejectedBeforeWriting() {
    TableFunctionNode node =
        new TableFunctionNode(
            new PlanNodeId("id"), "test", new EmptyTableFunctionHandle(), List.of(), List.of());

    ByteBuffer buffer = ByteBuffer.allocate(128);
    assertRewriteRequired(() -> node.serialize(buffer));
    assertEquals(0, buffer.position());

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    assertRewriteRequired(() -> node.serialize(new DataOutputStream(bytes)));
    assertEquals(0, bytes.size());
  }

  @Test
  public void testDeserializationRejectedBeforeReadingAttributes() {
    ByteBuffer buffer = ByteBuffer.allocate(PlanNodeType.BYTES);
    PlanNodeType.TABLE_FUNCTION_NODE.serialize(buffer);
    buffer.flip();
    assertRewriteRequired(() -> PlanNodeType.deserialize(buffer));
  }

  private static void assertRewriteRequired(ThrowingRunnable operation) {
    UnsupportedOperationException exception =
        assertThrows(UnsupportedOperationException.class, operation);
    assertTrue(exception.getMessage().contains(TableFunctionNode.class.getSimpleName()));
    assertTrue(exception.getMessage().contains(TableFunctionProcessorNode.class.getSimpleName()));
  }
}
