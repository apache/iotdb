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
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;

import static org.apache.iotdb.commons.utils.CommonDateTimeUtils.saturateToLong;
import static org.apache.ratis.thirdparty.com.google.common.math.LongMath.saturatedAdd;

public class DateBinFunctionColumnTransformer extends UnaryColumnTransformer {

  private static final long NANOSECONDS_IN_MILLISECOND = 1_000_000;
  private static final long NANOSECONDS_IN_MICROSECOND = 1_000;
  private static final long NANOSECONDS_IN_DAY = 86_400_000_000_000L;
  private static final BigInteger NANOSECONDS_PER_SECOND = BigInteger.valueOf(1_000_000_000);

  private final int monthDuration;
  private final long nonMonthDuration;
  private final long origin;
  private final ZoneId zoneId;
  // When the query has a TZ() clause, month bins and whole-day bins step on the local calendar of
  // the query time zone, so a DST day is 23 or 25 hours long; shorter bins keep a constant
  // physical width, so the repeated hour of a DST fall-back is split into two bins. The origin
  // stays the grid anchor: the default origin 0 anchors the grid at 1970-01-01T00:00 local time,
  // while an explicit origin is a fixed boundary and its local wall-clock time in the query time
  // zone is the grid start.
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
   * The wall clock anchor of the bin grid. An explicit origin keeps its wall-clock time in the
   * query time zone, so it stays the boundary the user pinned. Only the default origin 0 is a
   * calendar reference under TZ(): it anchors the grid at 1970-01-01T00:00 local time instead of at
   * the wall clock of the Unix epoch in that zone. An explicitly written 0 is indistinguishable
   * from the omitted form and is treated as the default.
   */
  private static LocalDateTime convertToCalendarAnchor(
      long origin, ZoneId zoneId, boolean timeZoneAware) {
    if (timeZoneAware && origin == 0) {
      return LocalDateTime.of(1970, 1, 1, 0, 0);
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

  /**
   * The [start, end) of the bin containing the source. Under TZ(), month bins and whole-day bins
   * step on the local calendar, while shorter bins keep a constant physical width so the repeated
   * hour of a DST fall-back is split into two bins instead of one.
   */
  private static long[] binRange(
      long source,
      long origin,
      int monthDuration,
      long nonMonthDuration,
      ZoneId zoneId,
      boolean timeZoneAware) {
    // return source if interval is 0
    if (monthDuration == 0 && nonMonthDuration == 0) {
      return new long[] {source, source};
    }
    if (monthDuration != 0) {
      return monthBinRange(source, origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware);
    }
    if (!timeZoneAware) {
      return nonMonthBinRangeInAbsoluteTime(source, origin, nonMonthDuration);
    }
    if (isWholeDayInterval(nonMonthDuration)) {
      return wholeDayBinRange(source, origin, nonMonthDuration, zoneId);
    }
    // the default origin 0 anchors sub-day bins at the local epoch instant
    long anchoredOrigin =
        origin != 0 ? origin : convertToTimestamp(LocalDateTime.of(1970, 1, 1, 0, 0), zoneId);
    return nonMonthBinRangeInAbsoluteTime(source, anchoredOrigin, nonMonthDuration);
  }

  /**
   * Month bins step on the local calendar. The converted instants are checked afterwards because a
   * boundary inside a repeated local hour resolves to the earlier offset, which could otherwise put
   * the bin before its own source or leave the source outside the bin.
   */
  private static long[] monthBinRange(
      long source,
      long origin,
      int monthDuration,
      long nonMonthDuration,
      ZoneId zoneId,
      boolean timeZoneAware) {
    LocalDateTime sourceDate = convertToLocalDateTime(source, zoneId);
    LocalDateTime originDate = convertToCalendarAnchor(origin, zoneId, timeZoneAware);
    long completedCycles = ChronoUnit.MONTHS.between(originDate, sourceDate) / monthDuration;
    LocalDateTime binStart =
        addMonthCycles(originDate, completedCycles, monthDuration, nonMonthDuration);
    if (binStart.isAfter(sourceDate)) {
      binStart = addMonthCycles(binStart, -1, monthDuration, nonMonthDuration);
    }
    long startTime = convertToTimestamp(binStart, zoneId);
    long endTime =
        convertToTimestamp(addMonthCycles(binStart, 1, monthDuration, nonMonthDuration), zoneId);
    if (startTime > source) {
      binStart = addMonthCycles(binStart, -1, monthDuration, nonMonthDuration);
    } else if (endTime <= source) {
      binStart = addMonthCycles(binStart, 1, monthDuration, nonMonthDuration);
    }
    return new long[] {
      convertToTimestamp(binStart, zoneId),
      convertToTimestamp(addMonthCycles(binStart, 1, monthDuration, nonMonthDuration), zoneId)
    };
  }

  private static LocalDateTime addMonthCycles(
      LocalDateTime dateTime, long cycles, int monthDuration, long nonMonthDuration) {
    return dateTime
        .plusNanos(getNanoTimeStamp(nonMonthDuration) * cycles)
        .plusMonths(cycles * monthDuration);
  }

  public static long dateBin(
      long source,
      long origin,
      int monthDuration,
      long nonMonthDuration,
      ZoneId zoneId,
      boolean timeZoneAware) {
    return binRange(source, origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware)[0];
  }

  /**
   * Computes the start of a pure duration bin on the wall clock of the query time zone: whole
   * cycles are stepped in local time from the grid anchor, so a one-day bin starts at local
   * midnight and follows the local calendar across DST changes. Nanoseconds are kept in BigInteger
   * because LocalDateTime spans about a billion years, far beyond the 292 years a long of
   * nanoseconds can hold.
   */
  private static LocalDateTime dateBinNonMonthWallClock(
      LocalDateTime sourceDate, LocalDateTime gridStart, long nonMonthDuration) {
    BigInteger stepNanos = BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration));
    BigInteger offsetNanos = wallClockNanosBetween(gridStart, sourceDate);
    BigInteger completedCycles = offsetNanos.divide(stepNanos);
    // divide() truncates toward zero; an offset before the grid start needs one more cycle back
    // so the bin start is the last grid point at or before the source on the wall clock
    if (offsetNanos.signum() < 0 && offsetNanos.remainder(stepNanos).signum() != 0) {
      completedCycles = completedCycles.subtract(BigInteger.ONE);
    }
    return plusNanos(gridStart, completedCycles.multiply(stepNanos));
  }

  /**
   * Whole-day bins step on the local calendar, so a DST day is 23 or 25 hours long. The converted
   * instants are checked for the same reason as month bins and the bin is moved one cycle when it
   * would not contain the source.
   */
  private static long[] wholeDayBinRange(
      long source, long origin, long nonMonthDuration, ZoneId zoneId) {
    LocalDateTime binStart =
        dateBinNonMonthWallClock(
            convertToLocalDateTime(source, zoneId),
            convertToCalendarAnchor(origin, zoneId, true),
            nonMonthDuration);
    BigInteger stepNanos = BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration));
    long startTime = convertToTimestamp(binStart, zoneId);
    long endTime = convertToTimestamp(plusNanos(binStart, stepNanos), zoneId);
    if (startTime > source) {
      binStart = plusNanos(binStart, stepNanos.negate());
    } else if (endTime <= source) {
      binStart = plusNanos(binStart, stepNanos);
    }
    return new long[] {
      convertToTimestamp(binStart, zoneId),
      convertToTimestamp(plusNanos(binStart, stepNanos), zoneId)
    };
  }

  public long[] dateBinStartEnd(long source) {
    return dateBinStartEnd(source, false);
  }

  public long[] dateBinStartEndClosed(long source) {
    return dateBinStartEnd(source, true);
  }

  private long[] dateBinStartEnd(long source, boolean closedEnd) {
    if (monthDuration == 0 && nonMonthDuration == 0) {
      return new long[] {source, source};
    }
    long[] range = binRange(source, origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware);
    if (closedEnd) {
      range[1] = saturatedAdd(range[1], -1);
    }
    return range;
  }

  public static long nextDateBin(int monthDuration, ZoneId zoneId, long currentTime) {
    LocalDateTime currentDateTime = convertToLocalDateTime(currentTime, zoneId);
    LocalDateTime nextDateTime = currentDateTime.plusMonths(monthDuration);
    return convertToTimestamp(nextDateTime, zoneId);
  }

  /**
   * Steps a pure duration bin to the next one. Under TZ(), whole-day bins step on the local
   * calendar, while shorter bins keep a constant physical width and step in absolute time.
   */
  public static long nextDateBin(long nonMonthDuration, ZoneId zoneId, long currentTime) {
    if (!isWholeDayInterval(nonMonthDuration)) {
      return saturatedAdd(currentTime, nonMonthDuration);
    }
    LocalDateTime currentDateTime = convertToLocalDateTime(currentTime, zoneId);
    LocalDateTime nextDateTime =
        plusNanos(currentDateTime, BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration)));
    return convertToTimestamp(nextDateTime, zoneId);
  }

  public static long nextDateBin(long nonMonthDuration, long currentTime) {
    return saturatedAdd(currentTime, nonMonthDuration);
  }

  private static long[] nonMonthBinRangeInAbsoluteTime(
      long source, long origin, long nonMonthDuration) {
    try {
      long startTime = getNonMonthDateBinStart(source, origin, nonMonthDuration);
      return new long[] {startTime, saturatedAdd(startTime, nonMonthDuration)};
    } catch (ArithmeticException e) {
      BigInteger startTime =
          getNonMonthDateBinStartWithBigInteger(source, origin, nonMonthDuration);
      return new long[] {
        saturateToLong(startTime),
        saturateToLong(startTime.add(BigInteger.valueOf(nonMonthDuration)))
      };
    }
  }

  // a bin width of whole days follows the local calendar under TZ(), a shorter one does not
  public static boolean isWholeDayInterval(long nonMonthDuration) {
    return getNanoTimeStamp(nonMonthDuration) % NANOSECONDS_IN_DAY == 0;
  }

  /** The wall clock value of a bin boundary in the query time zone. */
  public static LocalDateTime toWallClock(long timestamp, ZoneId zoneId) {
    return convertToLocalDateTime(timestamp, zoneId);
  }

  /** The instant of a wall clock value in the query time zone. */
  public static long toTimestamp(LocalDateTime dateTime, ZoneId zoneId) {
    return convertToTimestamp(dateTime, zoneId);
  }

  /**
   * Steps a whole-day gap fill cursor on the wall clock. The cursor stays unadjusted: a boundary
   * inside a DST gap is resolved only when it is converted to a timestamp, so the following cycles
   * are not shifted by the resolution.
   */
  public static LocalDateTime nextWallClockDateBin(long nonMonthDuration, LocalDateTime current) {
    return plusNanos(current, BigInteger.valueOf(getNanoTimeStamp(nonMonthDuration)));
  }

  /** Steps a month gap fill cursor on the wall clock, see {@link #nextWallClockDateBin}. */
  public static LocalDateTime nextWallClockDateBin(int monthDuration, LocalDateTime current) {
    return current.plusMonths(monthDuration);
  }

  /**
   * The wall clock boundary of the first gap fill bucket. startTime is a bucket start instant that
   * may have been shifted forward when its boundary fell into a DST gap, so the boundary is
   * re-projected from the grid anchor; if the grid does not produce startTime (it was not a bucket
   * start after all), the wall clock of startTime is kept.
   */
  public static LocalDateTime gapFillStartCursor(
      long origin,
      long startTime,
      int monthDuration,
      long nonMonthDuration,
      ZoneId zoneId,
      boolean timeZoneAware) {
    LocalDateTime sourceDate = convertToLocalDateTime(startTime, zoneId);
    LocalDateTime gridStart = convertToCalendarAnchor(origin, zoneId, timeZoneAware);
    LocalDateTime boundary;
    if (monthDuration != 0) {
      long cycles = ChronoUnit.MONTHS.between(gridStart, sourceDate) / monthDuration;
      boundary = addMonthCycles(gridStart, cycles, monthDuration, nonMonthDuration);
      if (boundary.isAfter(sourceDate)) {
        boundary = addMonthCycles(boundary, -1, monthDuration, nonMonthDuration);
      }
    } else {
      boundary = dateBinNonMonthWallClock(sourceDate, gridStart, nonMonthDuration);
    }
    return convertToTimestamp(boundary, zoneId) == startTime ? boundary : sourceDate;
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
