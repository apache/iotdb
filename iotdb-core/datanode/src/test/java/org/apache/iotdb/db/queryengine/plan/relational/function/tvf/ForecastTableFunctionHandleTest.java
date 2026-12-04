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

package org.apache.iotdb.db.queryengine.plan.relational.function.tvf;

import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.ForecastTableFunction.ForecastTableFunctionHandle;
import org.apache.iotdb.udf.api.type.Type;

import org.junit.Test;

import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class ForecastTableFunctionHandleTest {
  private ForecastTableFunctionHandle handle() {
    return new ForecastTableFunctionHandle(
        true,
        2880,
        "chronos2",
        Collections.singletonMap("batch_size", "16"),
        96,
        123456L,
        3600000L,
        Arrays.asList(Type.FLOAT, Type.DOUBLE));
  }

  @Test
  public void testHandleRetainsLegacyBytes() {
    byte[] legacyBytes =
        Base64.getDecoder()
            .decode(
                "AAAACGNocm9ub3MyAAALQAAAAGAAAAAAAAHiQAAAAAAANu6AAQAAAAEA"
                    + "AAAKYmF0Y2hfc2l6ZQAAAAIxNgAAAAIDBA==");
    ForecastTableFunctionHandle expected = handle();
    ForecastTableFunctionHandle restored = new ForecastTableFunctionHandle();
    restored.deserialize(legacyBytes);
    assertEquals(expected, restored);
    assertEquals(expected.hashCode(), restored.hashCode());
    assertArrayEquals(legacyBytes, expected.serialize());
  }
}
