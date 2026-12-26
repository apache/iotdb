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

package org.apache.iotdb.commons.udf.builtin;

import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.access.RowWindow;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameterValidator;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.type.Type;

import org.junit.Test;
import org.mockito.Mockito;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;

public class UDTFEqualSizeBucketAggSampleTest {

  @Test
  public void testExtremeAggregationUsesAbsoluteValueForInt() throws Exception {
    assertIntExtreme(-10, -10, 2);
  }

  @Test
  public void testExtremeAggregationUsesAbsoluteValueForLong() throws Exception {
    assertLongExtreme(-10, -10, 2);
  }

  @Test
  public void testExtremeAggregationUsesAbsoluteValueForFloat() throws Exception {
    assertFloatExtreme(-10, -10, 2);
  }

  @Test
  public void testExtremeAggregationUsesAbsoluteValueForDouble() throws Exception {
    assertDoubleExtreme(-10, -10, 2);
  }

  @Test
  public void testExtremeAggregationHandlesIntegerMinimumValues() throws Exception {
    assertIntExtreme(Integer.MIN_VALUE, Integer.MIN_VALUE, 1);
    assertLongExtreme(Long.MIN_VALUE, Long.MIN_VALUE, 1);
  }

  private void assertIntExtreme(int expected, Number... values) throws Exception {
    PointCollector collector = Mockito.mock(PointCollector.class);
    createUdtf(Type.INT32).transform(createRowWindow(Type.INT32, values), collector);
    Mockito.verify(collector).putInt(0, expected);
  }

  private void assertLongExtreme(long expected, Number... values) throws Exception {
    PointCollector collector = Mockito.mock(PointCollector.class);
    createUdtf(Type.INT64).transform(createRowWindow(Type.INT64, values), collector);
    Mockito.verify(collector).putLong(0, expected);
  }

  private void assertFloatExtreme(float expected, Number... values) throws Exception {
    PointCollector collector = Mockito.mock(PointCollector.class);
    createUdtf(Type.FLOAT).transform(createRowWindow(Type.FLOAT, values), collector);
    Mockito.verify(collector).putFloat(0, expected);
  }

  private void assertDoubleExtreme(double expected, Number... values) throws Exception {
    PointCollector collector = Mockito.mock(PointCollector.class);
    createUdtf(Type.DOUBLE).transform(createRowWindow(Type.DOUBLE, values), collector);
    Mockito.verify(collector).putDouble(0, expected);
  }

  private UDTFEqualSizeBucketAggSample createUdtf(Type type) throws Exception {
    UDFParameters parameters =
        new UDFParameters(
            List.of("root.sg.d1.s1"),
            List.of(type),
            Map.of("type", "extreme", "proportion", "0.5"));
    UDTFEqualSizeBucketAggSample udtf = new UDTFEqualSizeBucketAggSample();
    udtf.validate(new UDFParameterValidator(parameters));
    udtf.beforeStart(parameters, new UDTFConfigurations(ZoneId.of("UTC+8")));
    return udtf;
  }

  private RowWindow createRowWindow(Type type, Number... values) throws Exception {
    RowWindow rowWindow = Mockito.mock(RowWindow.class);
    Mockito.when(rowWindow.windowSize()).thenReturn(values.length);
    for (int i = 0; i < values.length; i++) {
      Row row = Mockito.mock(Row.class);
      Mockito.when(row.getTime()).thenReturn((long) i);
      switch (type) {
        case INT32:
          Mockito.when(row.getInt(0)).thenReturn(values[i].intValue());
          break;
        case INT64:
          Mockito.when(row.getLong(0)).thenReturn(values[i].longValue());
          break;
        case FLOAT:
          Mockito.when(row.getFloat(0)).thenReturn(values[i].floatValue());
          break;
        case DOUBLE:
          Mockito.when(row.getDouble(0)).thenReturn(values[i].doubleValue());
          break;
        default:
          throw new IllegalArgumentException("Unsupported test type: " + type);
      }
      Mockito.when(rowWindow.getRow(i)).thenReturn(row);
    }
    return rowWindow;
  }
}
