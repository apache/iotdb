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

package org.apache.iotdb.commons.udf.builtin.relational.tvf;

import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.DescribedSchema;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.type.Type;

import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.Assert.assertEquals;

/**
 * A VARIANT column is accepted as a placeholder by the builtin table functions at analyze time; the
 * FE refiner re-runs the analysis with the refined superType.
 */
public class VariantTableFunctionAnalyzeTest {

  private static TableArgument variantTableArgument() {
    return new TableArgument(
        List.of(Optional.of("time"), Optional.of("v")),
        List.of(Type.TIMESTAMP, Type.VARIANT),
        Collections.emptyList(),
        Collections.singletonList("time"),
        false);
  }

  @Test
  public void testCalculationColumnAcceptsVariantPlaceholder() throws UDFException {
    Map<String, Argument> arguments = new HashMap<>();
    arguments.put("DATA", variantTableArgument());
    arguments.put("UNIT", new ScalarArgument(Type.INT64, 1000L));

    TableFunctionAnalysis analysis = new DerivativeTableFunction().analyze(arguments);

    List<DescribedSchema.Field> fields = analysis.getProperColumnSchema().get().getFields();
    assertEquals(2, fields.size());
    // the time column keeps its type, the calculation output is statically typed DOUBLE
    assertEquals(Type.TIMESTAMP, fields.get(0).getType());
    assertEquals(Type.DOUBLE, fields.get(1).getType());
  }

  @Test
  public void testDerivedOutputTypeKeepsVariantPlaceholder() throws UDFException {
    Map<String, Argument> arguments = new HashMap<>();
    arguments.put("DATA", variantTableArgument());
    arguments.put("N", new ScalarArgument(Type.INT32, 10));

    TableFunctionAnalysis analysis = new SampleTableFunction().analyze(arguments);

    List<DescribedSchema.Field> fields = analysis.getProperColumnSchema().get().getFields();
    assertEquals(2, fields.size());
    assertEquals(Type.TIMESTAMP, fields.get(0).getType());
    // the output type is derived from the input column type, still a VARIANT placeholder
    assertEquals(Type.VARIANT, fields.get(1).getType());
  }
}
