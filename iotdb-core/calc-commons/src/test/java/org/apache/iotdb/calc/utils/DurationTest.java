/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iotdb.calc.utils;

import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class DurationTest {
  @Test
  public void testRoundingAndConversion() {
    Duration duration = new Duration(1500, MICROSECONDS);
    assertEquals(2, duration.toMillis());
    assertEquals(1, new Duration(1499, MICROSECONDS).toMillis());
    assertEquals(1500000, duration.roundTo(NANOSECONDS));
    assertEquals(1.5, duration.getValue(MILLISECONDS), 0);
    assertEquals(MILLISECONDS, duration.convertToMostSuccinctTimeUnit().getUnit());
    assertEquals(duration, new Duration(1.5, MILLISECONDS));
    assertEquals(duration.hashCode(), new Duration(1.5, MILLISECONDS).hashCode());
    assertEquals("1.50ms", duration.toString(MILLISECONDS));
  }

  @Test
  public void testParseAndFormat() {
    for (TimeUnit unit : TimeUnit.values()) {
      Duration duration = new Duration(1.25, unit);
      assertEquals(duration, Duration.valueOf(duration.toString()));
    }
    assertEquals(new Duration(90, SECONDS), Duration.valueOf(" 1.5 m "));
    assertEquals("1.00s", Duration.succinctNanos(1000000000).toString());
  }

  @Test
  public void testInvalidValues() {
    for (double value : new double[] {-1, Double.NaN, Double.POSITIVE_INFINITY}) {
      assertThrows(IllegalArgumentException.class, () -> new Duration(value, SECONDS));
    }
    assertThrows(IllegalArgumentException.class, () -> Duration.valueOf("1sec"));
    assertThrows(IllegalArgumentException.class, () -> Duration.valueOf(""));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Duration(Double.MAX_VALUE, DAYS).roundTo(NANOSECONDS));
    assertThrows(NullPointerException.class, () -> new Duration(1, null));
  }
}
