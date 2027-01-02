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

package org.apache.iotdb.udf.api.relational.table.specification;

import org.apache.iotdb.udf.api.type.Type;

import org.junit.Assert;
import org.junit.Test;

public class ScalarParameterSpecificationTest {

  @Test
  public void rejectsVariantScalarParameters() {
    ScalarParameterSpecification.Builder builder =
        ScalarParameterSpecification.builder().name("arg").type(Type.VARIANT);
    Assert.assertThrows(IllegalArgumentException.class, builder::build);
    Assert.assertThrows(IllegalArgumentException.class, () -> builder.defaultValue(null).build());
    Assert.assertEquals(Type.INT32, builder.type(Type.INT32).defaultValue(42).build().getType());
  }
}
