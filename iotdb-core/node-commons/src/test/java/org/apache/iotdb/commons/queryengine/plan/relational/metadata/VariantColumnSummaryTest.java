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

package org.apache.iotdb.commons.queryengine.plan.relational.metadata;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.TypeFactory;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

public class VariantColumnSummaryTest {

  private static VariantColumnSummary collect(TSDataType[]... deviceTypes) {
    VariantColumnSummaryCollector collector = new VariantColumnSummaryCollector(List.of("v"));
    for (TSDataType[] types : deviceTypes) {
      collector.collect(types);
    }
    return collector.finish().get(0);
  }

  @Test
  public void testNumericWidening() {
    VariantColumnSummary summary =
        collect(new TSDataType[] {TSDataType.INT32}, new TSDataType[] {TSDataType.INT64});
    Assert.assertEquals(TypeFactory.getType(TSDataType.INT64), summary.getSuperType());
  }

  @Test
  public void testInt64WithFloatWidensToDouble() {
    // float cannot hold every long value, so the common type of INT64 and FLOAT is DOUBLE
    VariantColumnSummary summary =
        collect(new TSDataType[] {TSDataType.INT64}, new TSDataType[] {TSDataType.FLOAT});
    Assert.assertEquals(TypeFactory.getType(TSDataType.DOUBLE), summary.getSuperType());
    Assert.assertEquals(
        TypeFactory.getType(TSDataType.DOUBLE),
        collect(new TSDataType[] {TSDataType.FLOAT}, new TSDataType[] {TSDataType.INT64})
            .getSuperType());
    Assert.assertEquals(
        TypeFactory.getType(TSDataType.FLOAT),
        collect(new TSDataType[] {TSDataType.INT32}, new TSDataType[] {TSDataType.FLOAT})
            .getSuperType());
  }

  @Test
  public void testAllText() {
    VariantColumnSummary summary = collect(new TSDataType[] {TSDataType.TEXT});
    Assert.assertEquals(TypeFactory.getType(TSDataType.TEXT), summary.getSuperType());
  }

  @Test
  public void testMixedFamiliesNotComparable() {
    VariantColumnSummary summary =
        collect(new TSDataType[] {TSDataType.INT32}, new TSDataType[] {TSDataType.TEXT});
    Assert.assertNull(summary.getSuperType());
  }

  @Test
  public void testUnknownCombinesToTheOtherType() {
    // UNKNOWN (unresolved device type) is the identity: the superType of UNKNOWN and any type is
    // that type.
    VariantColumnSummary summary =
        collect(new TSDataType[] {TSDataType.INT64}, new TSDataType[] {TSDataType.UNKNOWN});
    Assert.assertEquals(TypeFactory.getType(TSDataType.INT64), summary.getSuperType());
    Assert.assertTrue(summary.getActualTypes().contains(TSDataType.UNKNOWN));
  }

  @Test
  public void testUnknownBetweenWideningTypes() {
    VariantColumnSummary summary =
        collect(
            new TSDataType[] {TSDataType.INT32},
            new TSDataType[] {TSDataType.UNKNOWN},
            new TSDataType[] {TSDataType.INT64});
    Assert.assertEquals(TypeFactory.getType(TSDataType.INT64), summary.getSuperType());
  }

  @Test
  public void testAllUnknownDeviceTypes() {
    VariantColumnSummary summary = collect(new TSDataType[] {TSDataType.UNKNOWN});
    Assert.assertNull(summary.getSuperType());
    Assert.assertTrue(summary.getActualTypes().contains(TSDataType.UNKNOWN));
  }

  @Test
  public void testSingleScalarTypeIsItsOwnSuperType() {
    VariantColumnSummary summary =
        collect(new TSDataType[] {TSDataType.BOOLEAN}, new TSDataType[] {TSDataType.BOOLEAN});
    Assert.assertEquals(TypeFactory.getType(TSDataType.BOOLEAN), summary.getSuperType());
  }

  @Test
  public void testIncomparablePairStaysNull() {
    VariantColumnSummary summary =
        collect(
            new TSDataType[] {TSDataType.INT32},
            new TSDataType[] {TSDataType.TEXT},
            new TSDataType[] {TSDataType.INT64});
    Assert.assertNull(summary.getSuperType());
  }

  @Test
  public void testNoDevices() {
    VariantColumnSummary summary = collect();
    Assert.assertNull(summary.getSuperType());
    Assert.assertTrue(summary.getActualTypes().isEmpty());
  }

  @Test
  public void testVariantActualTypeHasNoSuperType() {
    // a device-internal mixed VARIANT has no uniform type: the column has no superType, but
    // fetchSchema must still succeed so queries that do not need one keep working
    VariantColumnSummary summary = collect(new TSDataType[] {TSDataType.VARIANT});
    Assert.assertNull(summary.getSuperType());
    VariantColumnSummary mixed =
        collect(new TSDataType[] {TSDataType.INT32}, new TSDataType[] {TSDataType.VARIANT});
    Assert.assertNull(mixed.getSuperType());
  }
}
