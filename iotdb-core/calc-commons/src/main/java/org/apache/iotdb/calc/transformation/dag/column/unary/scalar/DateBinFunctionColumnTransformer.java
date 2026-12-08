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

package org.apache.iotdb.calc.transformation.dag.column.unary.scalar;

import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.unary.UnaryColumnTransformer;
import org.apache.iotdb.commons.conf.CommonDescriptor;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;

import static org.apache.iotdb.commons.utils.CommonDateTimeUtils.saturateToLong;
import static org.apache.ratis.thirdparty.com.google.common.math.LongMath.saturatedAdd;

public class DateBinFunctionColumnTransformer extends UnaryColumnTransformer {

  private static final long NANOSECONDS_IN_MILLISECOND = 1_000_000;
  private static final long NANOSECONDS_IN_MICROSECOND = 1_000;
  private static final BigInteger NANOSECONDS_PER_SECOND = BigInteger.valueOf(1_000_000_000);

  private final int monthDuration;
  private final long nonMonthDuration;
  private final long origin;
  private final ZoneId zoneId;
  // When the query has a TZ() clause, the bin grid is aligned with the local calendar of the
  // query time zone: the calendar date-time of the origin is interpreted as a local date-time,
  // so the default origin 0 anchors the grid at 1970-01-01T00:00 local time.
  private final boolean timeZoneAware;

  public DateBinFunctionColumnTransformer(
      Type returnType,
      long monthDuration,
      long nonMonthDuration,
      ColumnTransformer childColumnTransformer,
      long origin,
      ZoneId zoneId) {
    this(
        returnType, monthDuration, nonMonthDuration, childColumnTransformer, origin, zoneId, false);
  }

  public DateBinFunctionColumnTransformer(
      Type returnType,
      long monthDuration,
      long nonMonthDuration,
      ColumnTransformer childColumnTransformer,
      long origin,
      ZoneId zoneId,
      boolean timeZoneAware) {
    super(returnType, childColumnTransformer);
    this.monthDuration = (int) monthDuration;
    this.nonMonthDuration = nonMonthDuration;
    this.origin = origin;
    this.zoneId = zoneId;
    this.timeZoneAware = timeZoneAware;
  }

  // Harmonized to nanosecond timestamp accuracy
  private static LocalDateTime convertToLocalDateTime(long timestamp, ZoneId zoneId) {
    return LocalDateTime.ofInstant(convertToInstant(timestamp), zoneId);
  }

  private static Instant convertToInstant(long timestamp) {
    switch (CommonDescriptor.getInstance().getConfig().getTimestampPrecision()) {
      case "ms":
        return Instant.ofEpochMilli(timestamp);
      case "us":
        return Instant.ofEpochSecond(
            TimeUnit.MICROSECONDS.toSeconds(timestamp), (timestamp % 1_000_000) * 1000);
      case "ns":
        return Instant.ofEpochSecond(
            TimeUnit.NANOSECONDS.toSeconds(timestamp), timestamp % 1_000_000_000);
      default:
        throw new IllegalArgumentException(
            CalcMessages.EXCEPTION_UNSUPPORTED_PRECISION_CDB58979
                + CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    }
  }

  /**
   * The wall clock anchor of the bin grid. Under TZ() the origin is a calendar reference: its UTC
   * date-time is interpreted as a local date-time of the query time zone, so the default origin 0
   * anchors the grid at 1970-01-01T00:00 local time instead of at the wall clock of the Unix epoch
   * in that zone.
   */
  private static LocalDateTime convertToCalendarAnchor(
      long origin, ZoneId zoneId, boolean timeZoneAware) {
    if (timeZoneAware) {
      return LocalDateTime.ofInstant(convertToInstant(origin), ZoneOffset.UTC);
    }
    return convertToLocalDateTime(origin, zoneId);
  }

  private static BigInteger wallClockNanosBetween(LocalDateTime from, LocalDateTime to) {
    Duration duration = Duration.between(from, to);
    return BigInteger.valueOf(duration.getSeconds())
        .multiply(NANOSECONDS_PER_SECOND)
        .add(BigInteger.valueOf(duration.getNano()));
  }

  private static LocalDateTime plusNanos(LocalDateTime dateTime, BigInteger nanos) {
    BigInteger[] secondsAndNanos = nanos.divideAndRemainder(NANOSECONDS_PER_SECOND);
    return dateTime
        .plusSeconds(secondsAndNanos[0].longValue())
        .plusNanos(secondsAndNanos[1].longValue());
  }

  private static long convertToTimestamp(LocalDateTime dateTime, ZoneId zoneId) {
    // getEpochSecond() gives the whole seconds and getNano() the nanos inside the second, so the
    // milliseconds inside the second are counted exactly once. TimeUnit saturates at the long
    // bounds; the sub-second part must use the same saturating add, or a bin past the long range
    // wraps to the opposite end.
    Instant instant = dateTime.atZone(zoneId).toInstant();
    long epochSecond = instant.getEpochSecond();
    long nanoAdjustment = instant.getNano();

    switch (CommonDescriptor.getInstance().getConfig().getTimestampPrecision()) {
      case "ms":
        return saturatedAdd(
            TimeUnit.SECONDS.toMillis(epochSecond), nanoAdjustment / NANOSECONDS_IN_MILLISECOND);
      case "us":
        return saturatedAdd(
            TimeUnit.SECONDS.toMicros(epochSecond), nanoAdjustment / NANOSECONDS_IN_MICROSECOND);
      case "ns":
        return saturatedAdd(TimeUnit.SECONDS.toNanos(epochSecond), nanoAdjustment);
      default:
        throw new IllegalArgumentException(
            CalcMessages.EXCEPTION_UNKNOWN_PRECISION_0119BEB0
                + CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    }
  }

  private static long getNanoTimeStamp(long timestamp) {
    switch (CommonDescriptor.getInstance().getConfig().getTimestampPrecision()) {
      case "ms":
        return TimeUnit.MILLISECONDS.toNanos(timestamp);
      case "us":
        return TimeUnit.MICROSECONDS.toNanos(timestamp);
      case "ns":
        return timestamp;
      default:
        throw new IllegalArgumentException(
            CalcMessages.EXCEPTION_UNKNOWN_PRECISION_0119BEB0
                + CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    }
  }

  public static long dateBin(
      long source, long origin, int monthDuration, long nonMonthDuration, ZoneId zoneId) {
    return dateBin(source, origin, monthDuration, nonMonthDuration, zoneId, false);
  }

  public static long dateBin(
      long source,
      long origin,
      int monthDuration,
      long nonMonthDuration,
      ZoneId zoneId,
      boolean timeZoneAware) {
    // return source if interval is 0
    if (monthDuration == 0 && nonMonthDuration == 0) {
      return source;
    }
    if (monthDuration != 0) {
      // convert to LocalDateTime
      LocalDateTime sourceDate = convertToLocalDateTime(source, zoneId);
      LocalDateTime originDate = convertToCalendarAnchor(origin, zoneId, timeZoneAware);

      // calculate the number of months between the origin and source
      long monthsDiff = ChronoUnit.MONTHS.between(originDate, sourceDate);
      // calculate the number of month cycles completed
      long completedMonthCycles = monthsDiff / monthDuration;

      LocalDateTime binStart =
          originDate
              .plusNanos(getNanoTimeStamp(nonMonthDuration) * completedMonthCycles)
              .plusMonths(completedMonthCycles * monthDuration);

      if (binStart.isAfter(sourceDate)) {
        binStart =
            binStart.minusMonths(monthDuration).minusNanos(getNanoTimeStamp(nonMonthDuration));
      }

      return convertToTimestamp(binStart, zoneId);
    }

    if (timeZoneAware) {
      return convertToTimestamp(
          dateBinNonMonthWallClock(
              convertToLocalDateTime(source, zoneId), origin, nonMonthDuration, zoneId),
          zoneId);
    }

    try {
      return getNonMonthDateBinStart(source, origin, nonMonthDuration);
    } catch (ArithmeticException e) {
      return saturateToLong(
          getNonMonthDateBinStartWithBigInteger(source, origin, nonMonthDuration));
    }
  }

  /**
   * Computes the start of a pure duration bin on the wall clock of the query time zone: the
   * calendar date-time of the origin is the anchor and whole cycles are stepped in local time, so a
   * one-day bin starts at local midnight and follows the local calendar across DST changes.
   */
  private static LocalDateTime dateBinNonMonthWallClock(
      LocalDateTime sourceDate, long origin, long nonMonthDuration, ZoneId zoneId) {
    LocalDateTime originDate = convertToCalendarAnchor(origin, zoneId, true);
    BigInteger durationNanos = BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration));

    BigInteger diffNanos = wallClockNanosBetween(originDate, sourceDate);
    BigInteger[] quotientAndRemainder = diffNanos.divideAndRemainder(durationNanos);
    BigInteger completedCycles = quotientAndRemainder[0];
    if (diffNanos.signum() < 0 && quotientAndRemainder[1].signum() != 0) {
      completedCycles = completedCycles.subtract(BigInteger.ONE);
    }

    LocalDateTime binStart = plusNanos(originDate, completedCycles.multiply(durationNanos));
    if (binStart.isAfter(sourceDate)) {
      binStart = plusNanos(binStart, durationNanos.negate());
    }
    return binStart;
  }

  public long[] dateBinStartEnd(long source) {
    return dateBinStartEnd(source, false);
  }

  public long[] dateBinStartEndClosed(long source) {
    return dateBinStartEnd(source, true);
  }

  private long[] dateBinStartEnd(long source, boolean closedEnd) {
    // return source if interval is 0
    if (monthDuration == 0 && nonMonthDuration == 0) {
      return new long[] {source, source};
    }

    if (monthDuration != 0) {
      // convert to LocalDateTime
      LocalDateTime sourceDate = convertToLocalDateTime(source, zoneId);
      LocalDateTime originDate = convertToCalendarAnchor(origin, zoneId, timeZoneAware);

      // calculate the number of months between the origin and source
      long monthsDiff = ChronoUnit.MONTHS.between(originDate, sourceDate);
      // calculate the number of month cycles completed
      long completedMonthCycles = monthsDiff / monthDuration;

      LocalDateTime binStart =
          originDate
              .plusNanos(getNanoTimeStamp(nonMonthDuration) * completedMonthCycles)
              .plusMonths(completedMonthCycles * monthDuration);

      if (binStart.isAfter(sourceDate)) {
        binStart =
            binStart.minusMonths(monthDuration).minusNanos(getNanoTimeStamp(nonMonthDuration));
      }

      long startTime = convertToTimestamp(binStart, zoneId);
      long endTime = convertToTimestamp(binStart.plusMonths(monthDuration), zoneId);
      return new long[] {startTime, closedEnd ? saturatedAdd(endTime, -1) : endTime};
    }

    if (timeZoneAware) {
      LocalDateTime binStartDate =
          dateBinNonMonthWallClock(
              convertToLocalDateTime(source, zoneId), origin, nonMonthDuration, zoneId);
      long startTime = convertToTimestamp(binStartDate, zoneId);
      long endTime =
          convertToTimestamp(
              plusNanos(binStartDate, BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration))),
              zoneId);
      return new long[] {startTime, closedEnd ? saturatedAdd(endTime, -1) : endTime};
    }

    try {
      long startTime = getNonMonthDateBinStart(source, origin, nonMonthDuration);
      long endOffset = closedEnd ? nonMonthDuration - 1 : nonMonthDuration;
      return new long[] {startTime, saturatedAdd(startTime, endOffset)};
    } catch (ArithmeticException e) {
      BigInteger startTime =
          getNonMonthDateBinStartWithBigInteger(source, origin, nonMonthDuration);
      BigInteger endTime = startTime.add(BigInteger.valueOf(nonMonthDuration));
      if (closedEnd) {
        endTime = endTime.subtract(BigInteger.ONE);
      }
      return new long[] {saturateToLong(startTime), saturateToLong(endTime)};
    }
  }

  public static long nextDateBin(int monthDuration, ZoneId zoneId, long currentTime) {
    LocalDateTime currentDateTime = convertToLocalDateTime(currentTime, zoneId);
    LocalDateTime nextDateTime = currentDateTime.plusMonths(monthDuration);
    return convertToTimestamp(nextDateTime, zoneId);
  }

  /** Steps a pure duration bin on the wall clock of the query time zone. */
  public static long nextDateBin(long nonMonthDuration, ZoneId zoneId, long currentTime) {
    LocalDateTime currentDateTime = convertToLocalDateTime(currentTime, zoneId);
    LocalDateTime nextDateTime =
        plusNanos(currentDateTime, BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration)));
    return convertToTimestamp(nextDateTime, zoneId);
  }

  public static long nextDateBin(long nonMonthDuration, long currentTime) {
    return saturatedAdd(currentTime, nonMonthDuration);
  }

  private static long getNonMonthDateBinStart(long source, long origin, long nonMonthDuration) {
    long diff = Math.subtractExact(source, origin);
    long stepCount = Math.floorDiv(diff, nonMonthDuration);
    return Math.addExact(origin, Math.multiplyExact(stepCount, nonMonthDuration));
  }

  private static BigInteger getNonMonthDateBinStartWithBigInteger(
      long source, long origin, long nonMonthDuration) {
    BigInteger diff = BigInteger.valueOf(source).subtract(BigInteger.valueOf(origin));
    BigInteger duration = BigInteger.valueOf(nonMonthDuration);
    BigInteger[] quotientAndRemainder = diff.divideAndRemainder(duration);
    BigInteger n = quotientAndRemainder[0];
    if (diff.signum() < 0 && quotientAndRemainder[1].signum() != 0) {
      n = n.subtract(BigInteger.ONE);
    }
    return BigInteger.valueOf(origin).add(n.multiply(duration));
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder) {
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (!column.isNull(i)) {
        long result =
            dateBin(
                column.getLong(i), origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware);
        columnBuilder.writeLong(result);
      } else {
        // If source is null, return null
        columnBuilder.appendNull();
      }
    }
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (selection[i] && !column.isNull(i)) {
        long result =
            dateBin(
                column.getLong(i), origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware);
        columnBuilder.writeLong(result);
      } else {
        // If source is null, return null
        columnBuilder.appendNull();
      }
    }
  }
}
