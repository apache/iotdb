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
package org.apache.iotdb.db.utils;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.utils.DateTimeUtils;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;

import org.apache.tsfile.utils.TimeDuration;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.TimeZone;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class DateTimeUtilsTest {

  private ZoneOffset zoneOffset;
  private ZoneId zoneId;
  // 1546413207689
  // 2019-01-02T15:13:27.689+08:00
  private final long timestamp = 1546413207689L;
  private long delta;

  /** Test convertDatetimeStrToLong() method with different time precision. */
  @Test
  public void convertDatetimeStrToLongTest1() {
    zoneId = ZoneId.systemDefault();
    zoneOffset = zoneId.getRules().getOffset(LocalDateTime.of(2019, 1, 2, 15, 13, 27));
    delta = (ZoneOffset.ofHours(8).getTotalSeconds() - zoneOffset.getTotalSeconds()) * 1000L;
    testConvertDatetimeStrToLongWithoutMS(zoneOffset, zoneId, timestamp - 689 + delta);
    testConvertDatetimeStrToLongWithMS(zoneOffset, zoneId, timestamp + delta);
    testConvertDatetimeStrToLongWithMS2(zoneOffset, zoneId, timestamp - 9 + delta);
  }

  @Test
  public void convertDatetimeStrToLongTest2() {
    zoneOffset = ZoneOffset.UTC;
    zoneId = ZoneId.of("Etc/UTC");
    delta = 8 * 3600000;
    testConvertDatetimeStrToLongWithoutMS(zoneOffset, zoneId, timestamp - 689 + delta);
    testConvertDatetimeStrToLongWithMS(zoneOffset, zoneId, timestamp + delta);
    testConvertDatetimeStrToLongWithMS2(zoneOffset, zoneId, timestamp - 9 + delta);
  }

  @Test
  public void convertDatetimeStrToLongTest3() {
    zoneOffset = ZoneOffset.UTC;
    zoneId = ZoneId.of("Etc/UTC");
    delta = 8 * 3600000;
    // 2019-01-02T00:00:00.000+08:00
    long timestamp1 = 1546358400000L;
    testConvertDateStrToLong(zoneOffset, zoneId, timestamp1 + delta);
  }

  @Test
  public void convertDatetimeStrToLongTest4() {
    zoneOffset = ZoneOffset.UTC;
    try {
      DateTimeUtils.convertDatetimeStrToLong("1999-02-29T00:00:00.000", zoneOffset, 0, "ms");
      fail();
    } catch (Exception e) {
      assertEquals(
          "Text '1999-02-29T00:00:00.000' could not be parsed: Invalid date 'February 29' as '1999' is not a leap year",
          e.getMessage());
    }
  }

  @Test
  public void testExplicitTimestampOffsets() {
    assertEquals(
        0L,
        DateTimeUtils.convertDatetimeStrToLong(
            "1970-01-01T00:00:00z", ZoneOffset.ofHours(8), "ms"));
    assertEquals(
        0L,
        DateTimeUtils.convertDatetimeStrToLong(
            "1970-01-01T08:00:15+08:00:15", ZoneOffset.UTC, "ms"));
  }

  /** Test time precision is ms. */
  @Test
  public void convertDurationStrToLongTest1() {
    Assert.assertEquals(7000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "s", "ms"));
    Assert.assertEquals(
        420000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "m", "ms"));
    Assert.assertEquals(
        25200000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "h", "ms"));
    Assert.assertEquals(
        604800000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "d", "ms"));
    Assert.assertEquals(
        4233600000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "w", "ms"));
    Assert.assertEquals(
        18144000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "mo", "ms"));
    Assert.assertEquals(
        220752000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "y", "ms"));
    Assert.assertEquals(7L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "ms", "ms"));
    Assert.assertEquals(
        7L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7000, "us", "ms"));
    Assert.assertEquals(
        7L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7000000, "ns", "ms"));
  }

  @Test
  public void convertDurationStrToLongOverflowTest() {
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.convertDurationStrToLongForTest(Long.MAX_VALUE, "s", "ms"));
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.convertDurationStrToLongForTest(Long.MAX_VALUE, "ms", "us"));
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.convertDurationStrToLong("9223372036854775808ms"));
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.convertDurationStrToLong(0, Long.MAX_VALUE, "mo", "ms"));
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.convertDurationStrToLong(Long.MAX_VALUE, "1ms1s", "ms", false));
  }

  /** Test time precision is us. */
  @Test
  public void convertDurationStrToLongTest2() {
    Assert.assertEquals(
        7000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "s", "us"));
    Assert.assertEquals(
        420000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "m", "us"));
    Assert.assertEquals(
        25200000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "h", "us"));
    Assert.assertEquals(
        604800000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "d", "us"));
    Assert.assertEquals(
        4233600000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "w", "us"));
    Assert.assertEquals(
        18144000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "mo", "us"));
    Assert.assertEquals(
        220752000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "y", "us"));
    Assert.assertEquals(
        7000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "ms", "us"));
    Assert.assertEquals(7L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "us", "us"));
    Assert.assertEquals(
        7L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7000, "ns", "us"));
  }

  /** Test time precision is ns. */
  @Test
  public void convertDurationStrToLongTest3() {
    Assert.assertEquals(
        7000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "s", "ns"));
    Assert.assertEquals(
        420000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "m", "ns"));
    Assert.assertEquals(
        25200000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "h", "ns"));
    Assert.assertEquals(
        604800000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "d", "ns"));
    Assert.assertEquals(
        4233600000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "w", "ns"));
    Assert.assertEquals(
        18144000000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "mo", "ns"));
    Assert.assertEquals(
        220752000000000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "y", "ns"));
    Assert.assertEquals(
        7000000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "ms", "ns"));
    Assert.assertEquals(
        7000L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "us", "ns"));
    Assert.assertEquals(7L, DataNodeDateTimeUtils.convertDurationStrToLongForTest(7, "ns", "ns"));
  }

  @Test
  public void getInstantWithPrecisionTest() {
    // the epoch and later
    assertEquals(0L, DateTimeUtils.getInstantWithPrecision("1970-01-01T00:00:00+00:00", "ms"));
    assertEquals(0L, DateTimeUtils.getInstantWithPrecision("1970-01-01T00:00:00+00:00", "us"));
    assertEquals(0L, DateTimeUtils.getInstantWithPrecision("1970-01-01T00:00:00+00:00", "ns"));
    assertEquals(
        500_000L, DateTimeUtils.getInstantWithPrecision("1970-01-01T00:00:00.5+00:00", "us"));
    assertEquals(
        1_546_413_207_689L,
        DateTimeUtils.getInstantWithPrecision("2019-01-02T15:13:27.689123456+08:00", "ms"));
    assertEquals(
        1_546_413_207_689_123L,
        DateTimeUtils.getInstantWithPrecision("2019-01-02T15:13:27.689123456+08:00", "us"));
    assertEquals(
        1_546_413_207_689_123L,
        DateTimeUtils.getInstantWithPrecision(
            "2019-01-02T15:13:27.689123456+08:00", "microsecond"));
    assertEquals(
        1_546_413_207_689_123_456L,
        DateTimeUtils.getInstantWithPrecision("2019-01-02T15:13:27.689123456+08:00", "ns"));

    // whole seconds before the epoch
    assertEquals(-1_000L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59+00:00", "ms"));
    assertEquals(
        -1_000_000L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59+00:00", "us"));
    assertEquals(
        -1_000_000_000L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59+00:00", "ns"));

    // the largest instant that microsecond precision can hold, and the next one
    assertEquals(
        Long.MAX_VALUE,
        DateTimeUtils.getInstantWithPrecision("294247-01-10T04:00:54.775807+00:00", "us"));
    Assert.assertThrows(
        ArithmeticException.class,
        () -> DateTimeUtils.getInstantWithPrecision("294247-01-10T04:00:54.775808+00:00", "us"));
    assertEquals(
        Long.MIN_VALUE,
        DateTimeUtils.getInstantWithPrecision("1677-09-21T00:12:43.145224192Z", "ns"));
    Assert.assertThrows(
        ArithmeticException.class,
        () -> DateTimeUtils.getInstantWithPrecision("1677-09-21T00:12:43.145224191Z", "ns"));
  }

  @Test
  public void getInstantWithPrecisionBeforeEpochWithFractionTest() {
    assertEquals(-500L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.5+00:00", "ms"));
    assertEquals(
        -500_000L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.5+00:00", "us"));
    assertEquals(
        -500_000L,
        DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.5+00:00", "microsecond"));
    assertEquals(
        -500_000_000L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.5+00:00", "ns"));
    // the same instant written with a UTC+8 offset
    assertEquals(
        -500_000L, DateTimeUtils.getInstantWithPrecision("1970-01-01T07:59:59.5+08:00", "us"));

    assertEquals(
        -1L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.999999+00:00", "us"));
    assertEquals(
        -1_000_001L,
        DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:58.999999+00:00", "us"));
    assertEquals(
        -1L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.999999999+00:00", "ns"));

    // digits below the precision are rounded down, the same way for ms and us
    assertEquals(
        -1L, DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.999999+00:00", "ms"));
    assertEquals(
        -1_000_000L,
        DateTimeUtils.getInstantWithPrecision("1969-12-31T23:59:59.000000001+00:00", "us"));
  }

  /** Datetime literals in SQL reach getInstantWithPrecision through this method. */
  @Test
  public void convertDatetimeStrToLongBeforeEpochWithFractionTest() {
    assertEquals(
        -500_000L,
        DateTimeUtils.convertDatetimeStrToLong("1969-12-31T23:59:59.5Z", ZoneOffset.UTC, 0, "us"));
    assertEquals(
        -500_000L,
        DateTimeUtils.convertDatetimeStrToLong("1969-12-31 23:59:59.5", ZoneOffset.UTC, 0, "us"));
    // a 1970-01-01 local time in a UTC+8 session is still before the epoch
    assertEquals(
        -500_000L,
        DateTimeUtils.convertDatetimeStrToLong(
            "1970-01-01T07:59:59.500", ZoneOffset.ofHours(8), 0, "us"));
  }

  @Ignore
  /** Test convert duration including natural month unit. Time includes: 1970-01-01 ~ 1970-12-01 */
  @Test
  public void getConvertDurationIncludingMonthUnit() {
    // force the current session's timezone to be UTC
    IClientSession session = new InternalClientSession("getConvertDurationIncludingMonthUnit");
    session.setZoneId(ZoneId.of("UTC"));

    try {
      SessionManager.getInstance().registerSession(session);

      Assert.assertEquals(
          31 * 86400000L, DataNodeDateTimeUtils.convertDurationStrToLong(0, 1, "mo", "ms"));
      Assert.assertEquals(
          28 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(2678400000L, 1, "mo", "ms"));
      TimeZone.getTimeZone(ZoneOffset.UTC);
      Assert.assertEquals(
          31 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(5097600000L, 1, "mo", "ms"));
      Assert.assertEquals(
          30 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(7776000000L, 1, "mo", "ms"));
      Assert.assertEquals(
          31 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(10368000000L, 1, "mo", "ms"));
      Assert.assertEquals(
          30 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(13046400000L, 1, "mo", "ms"));
      Assert.assertEquals(
          31 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(15638400000L, 1, "mo", "ms"));
      Assert.assertEquals(
          31 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(18316800000L, 1, "mo", "ms"));
      Assert.assertEquals(
          30 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(20995200000L, 1, "mo", "ms"));
      Assert.assertEquals(
          31 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(23587200000L, 1, "mo", "ms"));
      Assert.assertEquals(
          30 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(26265600000L, 1, "mo", "ms"));
      Assert.assertEquals(
          31 * 86400000L,
          DataNodeDateTimeUtils.convertDurationStrToLong(28857600000L, 1, "mo", "ms"));
    } finally {
      // clean up the session after test
      SessionManager.getInstance().removeCurrSession();
    }
  }

  /** "- Nmo" in a date expression must go back N calendar months from the original time. */
  @Test
  public void dateExpressionSubtractNaturalMonthTest() {
    String[][] cases = {
      // expression, expected
      {"2024-03-15T00:00:00+00:00 - 1mo", "2024-02-15T00:00:00Z"},
      {"2024-02-15T00:00:00+00:00 - 1mo", "2024-01-15T00:00:00Z"},
      {"2025-03-15T00:00:00+00:00 - 1mo", "2025-02-15T00:00:00Z"},
      {"2024-03-15T00:00:00+00:00 - 2mo", "2024-01-15T00:00:00Z"},
      {"2024-01-15T00:00:00+00:00 - 1mo", "2023-12-15T00:00:00Z"},
      // month end is clamped, the same as for "+ 1mo"
      {"2024-03-31T00:00:00+00:00 - 1mo", "2024-02-29T00:00:00Z"},
      {"2025-03-31T00:00:00+00:00 - 1mo", "2025-02-28T00:00:00Z"},
      {"2024-05-31T00:00:00+00:00 - 1mo", "2024-04-30T00:00:00Z"},
      // mixed units are applied from left to right (compound durations are tree syntax only)
      {"2024-03-31T00:00:00+00:00 - 1mo1d", "2024-02-28T00:00:00Z", "tree"},
      {"2024-03-15T00:00:00+00:00 - 1w2d", "2024-03-06T00:00:00Z", "tree"},
      {"2024-03-31T00:00:00+00:00 - 1mo - 1d", "2024-02-28T00:00:00Z"},
      // negative timestamp
      {"1969-03-15T00:00:00+00:00 - 1mo", "1969-02-15T00:00:00Z"},
      // an intermediate timestamp of -1 is a real anchor, not a missing one
      {"1970-01-01T00:00:00+00:00 - 1ms - 1mo", "1969-11-30T23:59:59.999Z"},
      {"1970-01-01T00:00:00+00:00 - 1ms1mo", "1969-11-30T23:59:59.999Z", "tree"},
      {"1970-01-01T00:00:00+00:00 - 1ms + 1mo", "1970-01-31T23:59:59.999Z"},
      // subtraction is the inverse of addition
      {"2024-02-15T00:00:00+00:00 + 1mo - 1mo", "2024-02-15T00:00:00Z"},
      // addition is unchanged
      {"2024-02-15T00:00:00+00:00 + 1mo", "2024-03-15T00:00:00Z"},
      {"2024-01-31T00:00:00+00:00 + 1mo", "2024-02-29T00:00:00Z"},
    };
    assertDateExpressions("UTC", cases);
  }

  /** Natural months are counted in the session time zone, keeping the local time across DST. */
  @Test
  public void dateExpressionSubtractNaturalMonthWithTimeZoneTest() {
    assertDateExpressions(
        "America/New_York",
        new String[][] {
          {"2024-04-15T12:00:00-04:00 - 1mo", "2024-03-15T16:00:00Z"},
          {"2024-03-15T12:00:00-04:00 - 1mo", "2024-02-15T17:00:00Z"},
        });
    assertDateExpressions(
        "Asia/Kolkata",
        new String[][] {{"2024-03-01T00:00:00+05:30 - 1mo", "2024-01-31T18:30:00Z"}});
  }

  /**
   * Natural months are counted from the same calendar instant at every timestamp precision, and the
   * sub-millisecond part of the timestamp survives the month step.
   */
  @Test
  public void dateExpressionNaturalMonthSubMillisecondPrecisionTest() {
    String[][] cases = {
      {"2024-01-16T00:00:00+00:00 - 1mo", "2023-12-16T00:00:00Z"},
      {"2024-01-16T00:00:00+00:00 + 1mo", "2024-02-16T00:00:00Z"},
      {"2024-03-31T00:00:00+00:00 - 1mo", "2024-02-29T00:00:00Z"},
      {"2024-01-31T00:00:00+00:00 + 1mo", "2024-02-29T00:00:00Z"},
      {"2024-02-15T00:00:00+00:00 + 1mo - 1mo", "2024-02-15T00:00:00Z"},
      {"2024-01-16T00:00:00.000500+00:00 - 1mo", "2023-12-16T00:00:00.000500Z"},
      {"1969-03-15T00:00:00+00:00 - 1mo", "1969-02-15T00:00:00Z"},
    };
    assertDateExpressions("UTC", "us", cases);
    assertDateExpressions("UTC", "ns", cases);
    // A pre-1970 timestamp with a sub-millisecond part: the calendar is anchored at the
    // millisecond the timestamp falls in, which is below it. This is ns only because
    // DateTimeUtils.getInstantWithPrecision reads such a literal 999999us too high at us
    // precision, which is a separate problem on master.
    assertDateExpressions(
        "UTC",
        "ns",
        new String[][] {{"1969-03-15T00:00:00.000500+00:00 - 1mo", "1969-02-15T00:00:00.000500Z"}});
  }

  private void assertDateExpressions(String sessionZone, String[][] cases) {
    assertDateExpressions(sessionZone, "ms", cases);
  }

  private void assertDateExpressions(String sessionZone, String precision, String[][] cases) {
    ZoneId zoneId = ZoneId.of(sessionZone);
    IClientSession session = new InternalClientSession("dateExpressionNaturalMonthTest");
    session.setZoneId(zoneId);
    String previousPrecision = CommonDescriptor.getInstance().getConfig().getTimestampPrecision();
    CommonDescriptor.getInstance().getConfig().setTimestampPrecision(precision);
    DateTimeUtils.initTimestampPrecision();
    SqlParser tableParser = new SqlParser();
    try {
      SessionManager.getInstance().registerSession(session);
      for (String[] c : cases) {
        long expected = toPrecision(Instant.parse(c[1]), precision);
        Assert.assertEquals(
            precision + " tree: " + c[0],
            expected,
            (long) DataNodeDateTimeUtils.parseDateTimeExpressionToLong(c[0], zoneId));
        if (c.length > 2) {
          continue;
        }
        Assert.assertEquals(
            precision + " table: " + c[0],
            expected,
            ((LongLiteral) tableParser.createExpression(c[0], zoneId)).getParsedValue());
      }
    } finally {
      SessionManager.getInstance().removeCurrSession();
      CommonDescriptor.getInstance().getConfig().setTimestampPrecision(previousPrecision);
      DateTimeUtils.initTimestampPrecision();
    }
  }

  private static long toPrecision(Instant instant, String precision) {
    switch (precision) {
      case "us":
        return instant.getEpochSecond() * 1000_000L + instant.getNano() / 1000;
      case "ns":
        return instant.getEpochSecond() * 1000_000_000L + instant.getNano();
      default:
        return instant.toEpochMilli();
    }
  }

  public void testConvertDatetimeStrToLongWithoutMS(
      ZoneOffset zoneOffset, ZoneId zoneId, long res) {
    String[] timeFormatWithoutMs =
        new String[] {
          "2019-01-02 15:13:27",
          "2019/01/02 15:13:27",
          "2019.01.02 15:13:27",
          "2019-01-02T15:13:27",
          "2019/01/02T15:13:27",
          "2019.01.02T15:13:27",
          "2019-01-02 15:13:27" + zoneOffset,
          "2019/01/02 15:13:27" + zoneOffset,
          "2019.01.02 15:13:27" + zoneOffset,
          "2019-01-02T15:13:27" + zoneOffset,
          "2019/01/02T15:13:27" + zoneOffset,
          "2019.01.02T15:13:27" + zoneOffset,
        };
    for (String str : timeFormatWithoutMs) {
      Assert.assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneOffset, 0, "ms"));
    }

    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneId));
    }
  }

  public void testConvertDatetimeStrToLongWithMS(ZoneOffset zoneOffset, ZoneId zoneId, long res) {
    String[] timeFormatWithoutMs =
        new String[] {
          "2019-01-02 15:13:27.689",
          "2019/01/02 15:13:27.689",
          "2019.01.02 15:13:27.689",
          "2019-01-02T15:13:27.689",
          "2019/01/02T15:13:27.689",
          "2019.01.02T15:13:27.689",
          "2019-01-02 15:13:27.689" + zoneOffset,
          "2019/01/02 15:13:27.689" + zoneOffset,
          "2019.01.02 15:13:27.689" + zoneOffset,
          "2019-01-02T15:13:27.689" + zoneOffset,
          "2019/01/02T15:13:27.689" + zoneOffset,
          "2019.01.02T15:13:27.689" + zoneOffset,
        };
    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneOffset, 0, "ms"));
    }

    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneId));
    }
  }

  public void testConvertDatetimeStrToLongWithMS2(ZoneOffset zoneOffset, ZoneId zoneId, long res) {
    String[] timeFormatWithoutMs =
        new String[] {
          "2019-01-02 15:13:27.680",
          "2019/01/02 15:13:27.680",
          "2019.01.02 15:13:27.680",
          "2019-01-02T15:13:27.680",
          "2019-01-02T15:13:27.680",
          "2019/01/02T15:13:27.680",
          "2019.01.02T15:13:27.680",
          "2019-01-02 15:13:27.680" + zoneOffset,
          "2019/01/02 15:13:27.680" + zoneOffset,
          "2019.01.02 15:13:27.680" + zoneOffset,
          "2019-01-02T15:13:27.680" + zoneOffset,
          "2019/01/02T15:13:27.680" + zoneOffset,
          "2019.01.02T15:13:27.680" + zoneOffset,
          "2019-01-02 15:13:27.68",
          "2019/01/02 15:13:27.68",
          "2019.01.02 15:13:27.68",
          "2019-01-02T15:13:27.68",
          "2019-01-02T15:13:27.68",
          "2019/01/02T15:13:27.68",
          "2019.01.02T15:13:27.68",
          "2019-01-02 15:13:27.68" + zoneOffset,
          "2019/01/02 15:13:27.68" + zoneOffset,
          "2019.01.02 15:13:27.68" + zoneOffset,
          "2019-01-02T15:13:27.68" + zoneOffset,
          "2019/01/02T15:13:27.68" + zoneOffset,
          "2019.01.02T15:13:27.68" + zoneOffset,
        };
    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneOffset, 0, "ms"));
    }

    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneId));
    }
  }

  public void testConvertDateStrToLong(ZoneOffset zoneOffset, ZoneId zoneId, long res) {
    String[] timeFormatWithoutMs =
        new String[] {
          "2019-01-02", "2019/01/02", "2019.01.02",
        };
    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneOffset, 0, "ms"));
    }

    for (String str : timeFormatWithoutMs) {
      assertEquals(res, DateTimeUtils.convertDatetimeStrToLong(str, zoneId));
    }
  }

  @Test
  public void testRegionZoneTimestamps() {
    ZoneId zone = ZoneId.of("America/New_York");
    assertEquals(
        Instant.parse("2026-01-01T17:00:00Z").toEpochMilli(),
        DateTimeUtils.convertDatetimeStrToLong("2026-01-01T12:00:00", zone, "ms"));
    assertEquals(
        Instant.parse("2026-07-01T16:00:00Z").toEpochMilli(),
        DateTimeUtils.convertDatetimeStrToLong("2026-07-01T12:00:00", zone, "ms"));
    assertEquals(
        Instant.parse("2026-07-01T04:00:00Z").toEpochMilli(),
        DateTimeUtils.convertDatetimeStrToLong("2026-07-01", zone, "ms"));
    assertEquals(
        Instant.parse("2026-07-01T17:00:00Z").toEpochMilli(),
        DateTimeUtils.convertDatetimeStrToLong("2026-07-01T12:00:00-05:00", zone, "ms"));
  }

  @Test
  public void testInvalidTimestampText() {
    for (String input :
        new String[] {
          "2026-12-04T03:33:17.083Zjunk",
          "2026-12-04T03:33:17.083+08:00junk",
          "1999-02-29 00:00:00.000",
          "not a date"
        }) {
      DateTimeParseException error =
          Assert.assertThrows(
              DateTimeParseException.class,
              () -> DateTimeUtils.convertDatetimeStrToLong(input, ZoneOffset.UTC, "ms"));
      assertEquals(input, error.getParsedString());
    }
    Assert.assertThrows(
        DateTimeException.class,
        () ->
            DateTimeUtils.convertDatetimeStrToLong(
                "2026-12-04T03:33:17.083Z[UTC]", ZoneOffset.UTC, "ms"));
  }

  @Test
  public void testConstructTimeDuration() {
    TimeDuration timeDuration = DataNodeDateTimeUtils.constructTimeDuration("1y1d1ns");
    Assert.assertEquals(12, timeDuration.monthDuration);
    Assert.assertEquals(86400_000L, timeDuration.nonMonthDuration);

    timeDuration = DataNodeDateTimeUtils.constructTimeDuration("1y1mo1d1ms1ns");
    Assert.assertEquals(13, timeDuration.monthDuration);
    Assert.assertEquals(86400_001L, timeDuration.nonMonthDuration);

    timeDuration = DataNodeDateTimeUtils.constructTimeDuration("1d1ns");
    Assert.assertEquals(0, timeDuration.monthDuration);
    Assert.assertEquals(86400_000L, timeDuration.nonMonthDuration);

    timeDuration = DataNodeDateTimeUtils.constructTimeDuration("1y");
    Assert.assertEquals(12, timeDuration.monthDuration);
    Assert.assertEquals(0, timeDuration.nonMonthDuration);

    timeDuration = DataNodeDateTimeUtils.constructTimeDuration("1mo");
    Assert.assertEquals(1, timeDuration.monthDuration);
    Assert.assertEquals(0, timeDuration.nonMonthDuration);

    timeDuration = DataNodeDateTimeUtils.constructTimeDuration("1y1mo");
    Assert.assertEquals(13, timeDuration.monthDuration);
    Assert.assertEquals(0, timeDuration.nonMonthDuration);

    timeDuration = DataNodeDateTimeUtils.constructTimeDuration("10000000000ms");
    Assert.assertEquals(10000000000L, timeDuration.nonMonthDuration);
  }

  @Test
  public void testConstructTimeDurationOverflow() {
    Assert.assertThrows(
        SemanticException.class, () -> DataNodeDateTimeUtils.constructTimeDuration("178956971y"));
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.constructTimeDuration("9223372036854775808ms"));
    Assert.assertThrows(
        SemanticException.class,
        () -> DataNodeDateTimeUtils.constructTimeDuration("9223372036854775807ms1ms"));
  }

  @Test
  public void testParseDateTimeExpressionOverflow() {
    Assert.assertThrows(
        SemanticException.class,
        () ->
            DataNodeDateTimeUtils.parseDateTimeExpressionToLong(
                "1970-01-01T00:00:00.001 + 9223372036854775807ms", ZoneOffset.UTC));
  }
}
