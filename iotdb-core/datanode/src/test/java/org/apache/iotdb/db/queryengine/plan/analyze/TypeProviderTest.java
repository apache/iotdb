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

package org.apache.iotdb.db.queryengine.plan.analyze;

import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;

import org.apache.tsfile.read.common.type.LongType;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * The variant column marks (the symbols whose physical column stays a VariantColumn) must survive
 * the fragment TypeProvider serialization.
 */
public class TypeProviderTest {

  private static TypeProvider newTypeProvider() {
    TypeProvider typeProvider = new TypeProvider(new HashMap<>(), null, new HashMap<>());
    Symbol variantColumn = new Symbol("v");
    Symbol alias = new Symbol("v_alias");
    Symbol plain = new Symbol("s1");
    typeProvider.putTableModelType(variantColumn, LongType.INT64);
    typeProvider.putTableModelType(alias, LongType.INT64);
    typeProvider.putTableModelType(plain, LongType.INT64);
    typeProvider.putVariantColumnSymbol(variantColumn);
    typeProvider.putVariantColumnSymbol(alias);
    return typeProvider;
  }

  @Test
  public void testVariantColumnSymbolsSurviveSerialization() throws Exception {
    // fragment dispatch pairs serialize(DataOutputStream) with deserialize(ByteBuffer)
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    newTypeProvider().serialize(new DataOutputStream(bytes));

    TypeProvider restored = TypeProvider.deserialize(ByteBuffer.wrap(bytes.toByteArray()));

    assertTrue(restored.isVariantColumnSymbol(new Symbol("v")));
    assertTrue(restored.isVariantColumnSymbol(new Symbol("v_alias")));
    assertFalse(restored.isVariantColumnSymbol(new Symbol("s1")));
    // the declared symbol types are serialized alongside
    assertSame(LongType.INT64, restored.getTableModelType(new Symbol("v")));
    assertSame(LongType.INT64, restored.getTableModelType(new Symbol("s1")));
  }

  @Test
  public void testProviderWithoutVariantMarksKeepsOriginalLayout() throws Exception {
    // a provider without marked symbols writes the original layout: no extra bytes follow, so an
    // older reader parses the same stream and a new reader reads no variant count
    TypeProvider typeProvider = new TypeProvider(new HashMap<>(), null, new HashMap<>());
    typeProvider.putTableModelType(new Symbol("v"), LongType.INT64);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    typeProvider.serialize(new DataOutputStream(bytes));

    ByteBuffer buffer = ByteBuffer.wrap(bytes.toByteArray());
    TypeProvider restored = TypeProvider.deserialize(buffer);

    assertEquals(0, buffer.remaining());
    assertFalse(restored.isVariantColumnSymbol(new Symbol("v")));
    assertSame(LongType.INT64, restored.getTableModelType(new Symbol("v")));
  }

  @Test
  public void testVariantMarksSerializedAsTrailingExtension() throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    newTypeProvider().serialize(new DataOutputStream(bytes));

    ByteBuffer buffer = ByteBuffer.wrap(bytes.toByteArray());
    TypeProvider restored = TypeProvider.deserialize(buffer);

    assertEquals(0, buffer.remaining());
    assertTrue(restored.isVariantColumnSymbol(new Symbol("v")));
    assertTrue(restored.isVariantColumnSymbol(new Symbol("v_alias")));
    assertFalse(restored.isVariantColumnSymbol(new Symbol("s1")));
  }
}
