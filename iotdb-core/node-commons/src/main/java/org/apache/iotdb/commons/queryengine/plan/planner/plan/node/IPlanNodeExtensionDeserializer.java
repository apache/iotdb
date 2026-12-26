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

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Deserializes a PlanNode whose node type is registered as an extension type at runtime.
 *
 * <p>The node type id (a short) has already been consumed from the input when these methods are
 * called. The corresponding type id must be registered through {@link
 * PlanNodeType#registerExtensionNodeType(short, IPlanNodeExtensionDeserializer)} before
 * deserialization.
 */
public interface IPlanNodeExtensionDeserializer {

  PlanNode deserializeFromWAL(DataInputStream stream) throws IOException;

  PlanNode deserializeFromWAL(ByteBuffer buffer);

  PlanNode deserialize(ByteBuffer buffer);
}
