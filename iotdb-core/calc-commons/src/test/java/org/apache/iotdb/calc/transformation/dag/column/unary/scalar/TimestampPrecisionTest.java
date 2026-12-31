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

package org.apache.iotdb.calc.transformation.dag.column.unary.scalar;

import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Extract;
import org.apache.iotdb.commons.queryengine.utils.DateTimeUtils;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Optional;

import static org.junit.Assert.assertEquals;

/** Checks that CAST, FORMAT and EXTRACT read every digit of a us or ns timestamp. */
public class TimestampPrecisionTest {

  private static final Type TIMESTAMP = Type.fromTsDataType(TSDataType.TIMESTAMP);

  private String previousPrecision;

  @Before
  public void setUp() {
    previousPrecision = CommonDescriptor.getInstance().getConfig().getTimestampPrecision();
  }

  @After
  public void tearDown() {
    setPrecision(previousPrecision);
  }

  @Test
  public void castToStringKeepsSubMillisecondDigits() {
    setPrecision("ms");
    assertEquals("2024-01-01T08:00:01.123", castToString(1704067201123L, ZoneId.of("+08:00")));
    setPrecision("us");
    assertEquals(
        "2024-01-01T08:00:01.123456", castToString(1704067201123456L, ZoneId.of("+08:00")));
    setPrecision("ns");
    assertEquals(
        "2024-01-01T08:00:01.123456789", castToString(1704067201123456789L, ZoneId.of("+08:00")));
    assertEquals(
        "2024-01-01T08:00:01.123", castToString(1704067201123000000L, ZoneId.of("+08:00")));
  }

  @Test
  public void castToStringBeforeEpoch() {
    setPrecision("us");
    assertEquals("1969-12-31T23:59:59.999999", castToString(-1L, ZoneOffset.UTC));
    setPrecision("ns");
    assertEquals("1969-12-31T23:59:59.999999999", castToString(-1L, ZoneOffset.UTC));
    // the limits of an INT64 nanosecond timestamp
    assertEquals("1677-09-21T00:12:43.145224192", castToString(Long.MIN_VALUE, ZoneOffset.UTC));
    assertEquals("2262-04-11T23:47:16.854775807", castToString(Long.MAX_VALUE, ZoneOffset.UTC));
  }

  @Test
  public void castToDateBeforeEpoch() {
    for (String precision : new String[] {"ms", "us", "ns"}) {
      setPrecision(precision);
      assertEquals(precision, 19691231, castToDate(-1L));
      assertEquals(precision, 19700101, castToDate(0L));
    }
  }

  @Test
  public void formatKeepsSubMillisecondDigits() {
    setPrecision("us");
    assertEquals("2024-01-01 00:00:01.123456000", formatTimestamp(1704067201123456L));
    assertEquals("1969-12-31 23:59:59.999999000", formatTimestamp(-1L));
    setPrecision("ns");
    assertEquals("2024-01-01 00:00:01.123456789", formatTimestamp(1704067201123456789L));
    assertEquals("1969-12-31 23:59:59.999999999", formatTimestamp(-1L));
  }

  @Test
  public void extractBeforeEpoch() {
    for (String precision : new String[] {"ms", "us", "ns"}) {
      setPrecision(precision);
      assertEquals(precision, 1969L, extract(Extract.Field.YEAR, -1L));
      assertEquals(precision, 12L, extract(Extract.Field.MONTH, -1L));
      assertEquals(precision, 31L, extract(Extract.Field.DAY, -1L));
      assertEquals(precision, 23L, extract(Extract.Field.HOUR, -1L));
      assertEquals(precision, 59L, extract(Extract.Field.SECOND, -1L));
      assertEquals(precision, 999L, extract(Extract.Field.MS, -1L));
    }
  }

  private static void setPrecision(String precision) {
    CommonDescriptor.getInstance().getConfig().setTimestampPrecision(precision);
    DateTimeUtils.initTimestampPrecision();
  }

  private static String castToString(long timestamp, ZoneId zoneId) {
    return cast(TSDataType.STRING, timestamp, zoneId)
        .getBinary(0)
        .getStringValue(TSFileConfig.STRING_CHARSET);
  }

  private static int castToDate(long timestamp) {
    return cast(TSDataType.DATE, timestamp, ZoneOffset.UTC).getInt(0);
  }

  private static Column cast(TSDataType target, long timestamp, ZoneId zoneId) {
    Type targetType = Type.fromTsDataType(target);
    ColumnBuilder builder = targetType.createColumnBuilder(1);
    new CastFunctionColumnTransformer(
            targetType, new IdentityColumnTransformer(TIMESTAMP, 0), zoneId)
        .doTransform(new LongColumn(1, Optional.empty(), new long[] {timestamp}), builder);
    return builder.build();
  }

  private static String formatTimestamp(long timestamp) {
    Type stringType = Type.fromTsDataType(TSDataType.STRING);
    Binary pattern = new Binary("%1$tF %1$tT.%1$tN", TSFileConfig.STRING_CHARSET);
    ColumnBuilder builder = stringType.createColumnBuilder(1);
    new FormatColumnTransformer(
            stringType,
            Arrays.asList(
                new IdentityColumnTransformer(stringType, 0),
                new IdentityColumnTransformer(TIMESTAMP, 1)),
            ZoneOffset.UTC)
        .doTransform(
            Arrays.asList(
                new BinaryColumn(1, Optional.empty(), new Binary[] {pattern}),
                new LongColumn(1, Optional.empty(), new long[] {timestamp})),
            builder,
            1);
    return builder.build().getBinary(0).getStringValue(TSFileConfig.STRING_CHARSET);
  }

  private static long extract(Extract.Field field, long timestamp) {
    return ExtractTransformer.constructEvaluateFunction(field, ZoneOffset.UTC).apply(timestamp);
  }
}
