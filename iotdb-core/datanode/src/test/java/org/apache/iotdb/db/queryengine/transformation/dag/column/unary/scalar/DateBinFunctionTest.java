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

package org.apache.iotdb.db.queryengine.transformation.dag.column.unary.scalar;

import org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer;
import org.apache.iotdb.commons.conf.CommonDescriptor;

import org.apache.tsfile.read.common.type.TimestampType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.ZoneId;
import java.util.TimeZone;

import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.dateBin;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.nextDateBin;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class DateBinFunctionTest {

  private static final SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");
  private static final long MILLIS_IN_SECOND = 1000;
  private static final long MILLIS_IN_MINUTE = 60 * MILLIS_IN_SECOND;
  private static final long MILLIS_IN_HOUR = 60 * MILLIS_IN_MINUTE;
  private static final long MILLIS_IN_DAY = 24 * MILLIS_IN_HOUR;

  private final ZoneId zoneId = ZoneId.of("UTC+0");

  @Before
  public void before() {
    format.setTimeZone(TimeZone.getTimeZone("UTC"));
  }

  public long getTimestamp(String time) throws ParseException {
    return format.parse(time).getTime();
  }

  @Test
  public void testWithoutOrigin() throws ParseException {
    long result = dateBin(getTimestamp("2000-01-01 00:00:00.000"), 0, 0, MILLIS_IN_DAY, zoneId);
    assertEquals(getTimestamp("2000-01-01 00:00:00.000"), result);
  }

  @Test
  public void testOrigin() throws ParseException {
    long result =
        dateBin(
            getTimestamp("2000-01-01 01:30:00.000"),
            getTimestamp("2000-01-01 01:00:00.000"),
            0,
            MILLIS_IN_HOUR,
            zoneId);
    assertEquals(getTimestamp("2000-01-01 01:00:00.000"), result);
  }

  @Test
  public void testMonthInterval() throws ParseException {
    long result =
        dateBin(
            getTimestamp("2000-01-01 00:30:00.000"),
            getTimestamp("2000-01-01 00:00:00.000"),
            1,
            0,
            zoneId);
    assertEquals(getTimestamp("2000-01-01 00:00:00.000"), result);
  }

  @Test
  public void testOriginGtSource() throws ParseException {
    long result =
        dateBin(
            getTimestamp("2000-01-01 00:00:00.000"),
            getTimestamp("2000-05-01 00:00:00.000"),
            1,
            0,
            zoneId);
    assertEquals(getTimestamp("2000-01-01 00:00:00.000"), result);
  }

  @Test
  public void testOriginBeforeUnixEpoch() throws ParseException {
    long result =
        dateBin(
            getTimestamp("2000-01-01 00:00:00.000"),
            getTimestamp("1969-12-31 00:00:00.000"),
            0,
            MILLIS_IN_DAY,
            zoneId);
    assertEquals(getTimestamp("2000-01-01 00:00:00.000"), result);
  }

  @Test
  public void testZeroInterval() throws ParseException {
    long result =
        dateBin(
            getTimestamp("2000-01-01 00:00:00.000"),
            getTimestamp("2000-01-01 00:00:00.000"),
            0,
            0,
            zoneId);
    assertEquals(getTimestamp("2000-01-01 00:00:00.000"), result);
  }

  @Test
  public void testSourceBeforeUnixEpoch() throws ParseException {
    long result =
        dateBin(
            getTimestamp("1969-12-31 23:00:00.000"),
            getTimestamp("2000-01-01 00:00:00.000"),
            0,
            MILLIS_IN_DAY,
            zoneId);
    assertEquals(getTimestamp("1969-12-31 00:00:00.000"), result);
  }

  @Test
  public void testMonthIntervalWithSubSecondOrigin() throws ParseException {
    // 500 ms is 1970-01-01T00:00:00.500Z, 2678400500 ms is also exactly one month later
    assertEquals(500, dateBin(500, 500, 1, 0, zoneId));
    assertEquals(2678400500L, dateBin(2678400500L, 500, 1, 0, zoneId));
    // a point 200 ms into the next bin must still map to the start of that bin
    assertEquals(2678400500L, dateBin(2678400700L, 500, 1, 0, zoneId));
    // an origin far from the epoch must keep its sub-second part too
    long origin = getTimestamp("2024-03-15 00:00:00.500");
    assertEquals(origin, dateBin(origin, origin, 1, 0, zoneId));
    assertEquals(origin, dateBin(origin + MILLIS_IN_DAY, origin, 1, 0, zoneId));
    // before 1970, getEpochSecond() rounds toward negative infinity and getNano() stays
    // non-negative, so the sub-second origin is preserved on both sides of the epoch
    assertEquals(-500L, dateBin(-500L, -500L, 1, 0, zoneId));
    assertEquals(-2678400500L, dateBin(-2678399500L, -500L, 1, 0, zoneId));
  }

  @Test
  public void testMonthIntervalStartEndWithSubSecondOrigin() {
    DateBinFunctionColumnTransformer transformer =
        new DateBinFunctionColumnTransformer(TimestampType.TIMESTAMP, 1, 0, null, 500, zoneId);
    assertArrayEquals(
        new long[] {2678400500L, 5097600500L}, transformer.dateBinStartEnd(2678400700L));
  }

  @Test
  public void testNextDateBinWithSubSecondOrigin() {
    assertEquals(2678400500L, nextDateBin(1, zoneId, 500));
  }

  @Test
  public void testMonthBinPastLongRangeSaturates() {
    DateBinFunctionColumnTransformer transformer =
        new DateBinFunctionColumnTransformer(TimestampType.TIMESTAMP, 1, 0, null, 500, zoneId);
    long[] startEnd = transformer.dateBinStartEnd(Long.MAX_VALUE - 1000);
    assertEquals(9223372035446400500L, startEnd[0]);
    assertEquals(Long.MAX_VALUE, startEnd[1]);
    assertEquals(Long.MAX_VALUE, nextDateBin(1, zoneId, startEnd[0]));
  }

  @Test
  public void testMonthIntervalWithSubSecondOriginInMicrosecondPrecision() {
    setTimestampPrecision("us");
    assertEquals(1500, dateBin(1500, 1500, 1, 0, zoneId));
    // 2678400000000 us is one month after the epoch
    assertEquals(2678400001500L, dateBin(2678400001500L, 1500, 1, 0, zoneId));
    assertEquals(-1500L, dateBin(-1500L, -1500L, 1, 0, zoneId));
  }

  @Test
  public void testMonthIntervalWithSubSecondOriginInNanosecondPrecision() {
    setTimestampPrecision("ns");
    assertEquals(1_500_000L, dateBin(1_500_000L, 1_500_000L, 1, 0, zoneId));
  }

  @Test
  public void testDayIntervalWithTimeZone() throws ParseException {
    // 2025-12-31T16:00Z is 2026-01-01T00:00+08:00, the start of the local January day bin
    long source = getTimestamp("2025-12-31 16:00:00.000");
    ZoneId shanghai = ZoneId.of("Asia/Shanghai");
    assertEquals(source, dateBin(source, 0, 0, MILLIS_IN_DAY, shanghai, true));
    // without TZ() the bin grid stays absolute
    assertEquals(
        getTimestamp("2025-12-31 00:00:00.000"), dateBin(source, 0, 0, MILLIS_IN_DAY, shanghai));

    // local day bins of America/Chicago start at local midnight as well
    ZoneId chicago = ZoneId.of("America/Chicago");
    long june = getTimestamp("2024-06-15 12:00:00.000");
    assertEquals(
        getTimestamp("2024-06-15 05:00:00.000"), dateBin(june, 0, 0, MILLIS_IN_DAY, chicago, true));
    assertEquals(
        getTimestamp("2024-06-15 00:00:00.000"), dateBin(june, 0, 0, MILLIS_IN_DAY, chicago));
  }

  @Test
  public void testMonthIntervalWithTimeZone() throws ParseException {
    ZoneId chicago = ZoneId.of("America/Chicago");
    long june = getTimestamp("2024-06-15 12:00:00.000");
    // with TZ() the grid is anchored at the local month start (2024-06-01T00:00-05:00)
    assertEquals(getTimestamp("2024-06-01 05:00:00.000"), dateBin(june, 0, 1, 0, chicago, true));
    // without TZ() the origin keeps its absolute meaning (2024-05-31T18:00-05:00)
    assertEquals(getTimestamp("2024-05-31 23:00:00.000"), dateBin(june, 0, 1, 0, chicago));
  }

  @Test
  public void testExplicitOriginWithTimeZone() throws ParseException {
    ZoneId shanghai = ZoneId.of("Asia/Shanghai");
    // 2024-01-01T08:00+08:00, the instant 2024-01-01T00:00Z: an explicit origin is a fixed
    // boundary, so TZ() must not move it back to local midnight
    long origin = getTimestamp("2024-01-01 00:00:00.000");
    assertEquals(
        origin,
        dateBin(getTimestamp("2024-01-01 02:00:00.000"), origin, 0, MILLIS_IN_DAY, shanghai, true));
    assertEquals(
        origin + MILLIS_IN_DAY,
        dateBin(getTimestamp("2024-01-02 02:00:00.000"), origin, 0, MILLIS_IN_DAY, shanghai, true));
    // month bins keep the explicit anchor too: they start on the first day at 08:00 local time
    assertEquals(
        getTimestamp("2024-06-01 00:00:00.000"),
        dateBin(getTimestamp("2024-06-15 04:00:00.000"), origin, 1, 0, shanghai, true));
  }

  @Test
  public void testNextDateBinAcrossDst() throws ParseException {
    // 2024-03-10T00:00-06:00 = 2024-03-10T06:00Z; one local day later Chicago is on DST
    // (2024-03-11T00:00-05:00 = 2024-03-11T05:00Z), so the wall clock step is not 24 hours.
    ZoneId chicago = ZoneId.of("America/Chicago");
    assertEquals(
        getTimestamp("2024-03-11 05:00:00.000"),
        nextDateBin(MILLIS_IN_DAY, chicago, getTimestamp("2024-03-10 06:00:00.000")));
  }

  @Test
  public void testSubDayBinAcrossDstFallBack() throws ParseException {
    ZoneId chicago = ZoneId.of("America/Chicago");
    long millisInHalfHour = 30 * MILLIS_IN_MINUTE;
    // 2024-11-03 in Chicago falls back at 02:00 CDT; local 01:10 happens twice, at 06:10Z (CDT)
    // and at 07:10Z (CST). Half-hour bins must keep the two occurrences apart.
    long first = getTimestamp("2024-11-03 06:10:00.000");
    long second = getTimestamp("2024-11-03 07:10:00.000");
    assertEquals(
        getTimestamp("2024-11-03 06:00:00.000"),
        dateBin(first, 0, 0, millisInHalfHour, chicago, true));
    assertEquals(
        getTimestamp("2024-11-03 07:00:00.000"),
        dateBin(second, 0, 0, millisInHalfHour, chicago, true));

    // the closed range of the later occurrence contains it, so the time range iterator advances
    DateBinFunctionColumnTransformer transformer =
        new DateBinFunctionColumnTransformer(
            TimestampType.TIMESTAMP, 0, millisInHalfHour, null, 0, chicago, true);
    assertArrayEquals(
        new long[] {
          getTimestamp("2024-11-03 07:00:00.000"), getTimestamp("2024-11-03 07:29:59.999")
        },
        transformer.dateBinStartEndClosed(second));

    // a sub-day bin steps in absolute time instead of on the wall clock
    assertEquals(
        getTimestamp("2024-11-03 07:00:00.000"),
        nextDateBin(MILLIS_IN_HOUR, chicago, getTimestamp("2024-11-03 06:00:00.000")));
  }

  @Test
  public void testWholeDayBinOnDstFallBackDay() throws ParseException {
    ZoneId chicago = ZoneId.of("America/Chicago");
    // 2024-11-03 is a 25-hour local day: it starts at 00:00 CDT (05:00Z) and ends at
    // 00:00 CST on 2024-11-04 (06:00Z, exclusive)
    long start = getTimestamp("2024-11-03 05:00:00.000");
    assertEquals(
        start,
        dateBin(getTimestamp("2024-11-03 06:10:00.000"), 0, 0, MILLIS_IN_DAY, chicago, true));
    assertEquals(
        start,
        dateBin(getTimestamp("2024-11-03 07:10:00.000"), 0, 0, MILLIS_IN_DAY, chicago, true));
    DateBinFunctionColumnTransformer transformer =
        new DateBinFunctionColumnTransformer(
            TimestampType.TIMESTAMP, 0, MILLIS_IN_DAY, null, 0, chicago, true);
    assertArrayEquals(
        new long[] {start, getTimestamp("2024-11-04 06:00:00.000")},
        transformer.dateBinStartEnd(getTimestamp("2024-11-03 07:10:00.000")));
  }

  @Test
  public void testDayBinWithOriginInsideRepeatedHour() throws ParseException {
    ZoneId chicago = ZoneId.of("America/Chicago");
    // origin 01:10 local in its second occurrence (07:10Z); the wall clock floor of a source
    // 5 minutes earlier lands in the previous day and resolves its end to the earlier offset,
    // so the containment check moves the bin forward to the origin's day
    long origin = getTimestamp("2024-11-03 07:10:00.000");
    DateBinFunctionColumnTransformer transformer =
        new DateBinFunctionColumnTransformer(
            TimestampType.TIMESTAMP, 0, MILLIS_IN_DAY, null, origin, chicago, true);
    assertArrayEquals(
        new long[] {
          getTimestamp("2024-11-03 06:10:00.000"), getTimestamp("2024-11-04 07:10:00.000")
        },
        transformer.dateBinStartEnd(getTimestamp("2024-11-03 07:05:00.000")));
  }

  private static void setTimestampPrecision(String precision) {
    CommonDescriptor.getInstance().getConfig().setTimestampPrecision(precision);
  }

  @After
  public void after() {
    setTimestampPrecision("ms");
  }
}
