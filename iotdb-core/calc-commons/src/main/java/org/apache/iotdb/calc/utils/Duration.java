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

import org.apache.iotdb.calc.i18n.CalcMessages;

import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/*
 * Copyright 2010 Proofpoint, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// Adapted from io.airlift:units:1.7 (io/airlift/units/Duration.java).
// IoTDB changed the package, removed Jackson annotations, inlined argument checks
// and localized exception messages.
public final class Duration implements Comparable<Duration> {
  private static final Pattern PATTERN =
      Pattern.compile("^\\s*(\\d+(?:\\.\\d+)?)\\s*([a-zA-Z]+)\\s*$");

  // We iterate over the TIME_UNITS constant in convertToMostSuccinctTimeUnit()
  // instead of TimeUnit.values() as the latter results in non-trivial amount of memory
  // allocation when that method is called in a tight loop. The reason is that the values()
  // call allocates a new array at each call.
  private static final TimeUnit[] TIME_UNITS = TimeUnit.values();

  public static Duration nanosSince(long start) {
    return succinctNanos(System.nanoTime() - start);
  }

  public static Duration succinctNanos(long nanos) {
    return succinctDuration(nanos, NANOSECONDS);
  }

  public static Duration succinctDuration(double value, TimeUnit unit) {
    return new Duration(value, unit).convertToMostSuccinctTimeUnit();
  }

  private final double value;
  private final TimeUnit unit;

  public Duration(double value, TimeUnit unit) {
    if (Double.isInfinite(value)) {
      throw new IllegalArgumentException(
          format(CalcMessages.EXCEPTION_VALUE_IS_INFINITE_ARG_DB0E292D, value));
    }
    if (Double.isNaN(value)) {
      throw new IllegalArgumentException(CalcMessages.EXCEPTION_VALUE_IS_NOT_A_NUMBER_42D13442);
    }
    if (value < 0) {
      throw new IllegalArgumentException(
          format(CalcMessages.EXCEPTION_VALUE_IS_NEGATIVE_ARG_49946666, value));
    }
    requireNonNull(unit, CalcMessages.EXCEPTION_UNIT_IS_NULL_3EAFCD16);

    this.value = value;
    this.unit = unit;
  }

  public long toMillis() {
    return roundTo(MILLISECONDS);
  }

  public double getValue() {
    return value;
  }

  public TimeUnit getUnit() {
    return unit;
  }

  public double getValue(TimeUnit timeUnit) {
    requireNonNull(timeUnit, CalcMessages.EXCEPTION_TIMEUNIT_IS_NULL_CF79AB32);
    return value * (millisPerTimeUnit(this.unit) / millisPerTimeUnit(timeUnit));
  }

  public long roundTo(TimeUnit timeUnit) {
    requireNonNull(timeUnit, CalcMessages.EXCEPTION_TIMEUNIT_IS_NULL_CF79AB32);
    double rounded = Math.floor(getValue(timeUnit) + 0.5d);
    if (rounded > Long.MAX_VALUE) {
      throw new IllegalArgumentException(
          format(
              CalcMessages
                  .EXCEPTION_VALUE_ARG_ARG_IS_TOO_LARGE_TO_BE_REPRESENTED_IN_REQUESTED_UNIT_ARG_AS_A_LONG_ECD33ABE,
              value,
              unit,
              timeUnit));
    }
    return (long) rounded;
  }

  public Duration convertTo(TimeUnit timeUnit) {
    requireNonNull(timeUnit, CalcMessages.EXCEPTION_TIMEUNIT_IS_NULL_CF79AB32);
    return new Duration(getValue(timeUnit), timeUnit);
  }

  public Duration convertToMostSuccinctTimeUnit() {
    TimeUnit unitToUse = NANOSECONDS;
    for (TimeUnit unitToTest : TIME_UNITS) {
      // since time units are powers of ten, we can get rounding errors here, so fuzzy match
      if (getValue(unitToTest) > 0.9999) {
        unitToUse = unitToTest;
      } else {
        break;
      }
    }
    return convertTo(unitToUse);
  }

  @Override
  public String toString() {
    return toString(unit);
  }

  public String toString(TimeUnit timeUnit) {
    requireNonNull(timeUnit, CalcMessages.EXCEPTION_TIMEUNIT_IS_NULL_CF79AB32);
    double magnitude = getValue(timeUnit);
    String timeUnitAbbreviation = timeUnitToString(timeUnit);
    return format(Locale.ENGLISH, "%.2f%s", magnitude, timeUnitAbbreviation);
  }

  public static Duration valueOf(String duration) throws IllegalArgumentException {
    requireNonNull(duration, CalcMessages.EXCEPTION_DURATION_IS_NULL_BE0D64C6);
    if (duration.isEmpty()) {
      throw new IllegalArgumentException(CalcMessages.EXCEPTION_DURATION_IS_EMPTY_3F895C12);
    }

    Matcher matcher = PATTERN.matcher(duration);
    if (!matcher.matches()) {
      throw new IllegalArgumentException(
          format(
              CalcMessages.EXCEPTION_DURATION_IS_NOT_A_VALID_DATA_DURATION_STRING_ARG_9E7F39B8,
              duration));
    }

    double value = Double.parseDouble(matcher.group(1));
    String unitString = matcher.group(2);

    TimeUnit timeUnit = valueOfTimeUnit(unitString);
    return new Duration(value, timeUnit);
  }

  @Override
  public int compareTo(Duration o) {
    return Double.compare(getValue(MILLISECONDS), o.getValue(MILLISECONDS));
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    Duration duration = (Duration) o;

    return compareTo(duration) == 0;
  }

  @Override
  public int hashCode() {
    double value = getValue(MILLISECONDS);
    return Double.hashCode(value);
  }

  public static TimeUnit valueOfTimeUnit(String timeUnitString) {
    requireNonNull(timeUnitString, CalcMessages.EXCEPTION_TIMEUNITSTRING_IS_NULL_0281A873);
    return switch (timeUnitString) {
      case "ns" -> NANOSECONDS;
      case "us" -> MICROSECONDS;
      case "ms" -> MILLISECONDS;
      case "s" -> SECONDS;
      case "m" -> MINUTES;
      case "h" -> HOURS;
      case "d" -> DAYS;
      default ->
          throw new IllegalArgumentException(
              format(CalcMessages.EXCEPTION_UNKNOWN_TIME_UNIT_ARG_F064AF1C, timeUnitString));
    };
  }

  public static String timeUnitToString(TimeUnit timeUnit) {
    requireNonNull(timeUnit, CalcMessages.EXCEPTION_TIMEUNIT_IS_NULL_CF79AB32);
    return switch (timeUnit) {
      case NANOSECONDS -> "ns";
      case MICROSECONDS -> "us";
      case MILLISECONDS -> "ms";
      case SECONDS -> "s";
      case MINUTES -> "m";
      case HOURS -> "h";
      case DAYS -> "d";
      default ->
          throw new IllegalArgumentException(
              format(CalcMessages.EXCEPTION_UNSUPPORTED_TIME_UNIT_ARG_1721CE4A, timeUnit));
    };
  }

  private static double millisPerTimeUnit(TimeUnit timeUnit) {
    return switch (timeUnit) {
      case NANOSECONDS -> 1.0 / 1000000.0;
      case MICROSECONDS -> 1.0 / 1000.0;
      case MILLISECONDS -> 1;
      case SECONDS -> 1000;
      case MINUTES -> 1000 * 60;
      case HOURS -> 1000 * 60 * 60;
      case DAYS -> 1000 * 60 * 60 * 24;
      default ->
          throw new IllegalArgumentException(
              format(CalcMessages.EXCEPTION_UNSUPPORTED_TIME_UNIT_ARG_1721CE4A, timeUnit));
    };
  }
}
