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

package org.apache.iotdb.rpc;

import org.apache.iotdb.common.rpc.thrift.TSStatus;

import org.apache.thrift.transport.TSSLTransportFactory;
import org.apache.thrift.transport.TServerSocket;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.InetAddress;
import java.security.KeyStore;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collections;

public class RpcUtilsTest {

  @Test
  public void parseLongToDateWithPrecision() {
    DateTimeFormatter formatter = DateTimeFormatter.ISO_OFFSET_DATE_TIME;
    ZoneId zoneId = ZoneId.of("+0000");
    Assert.assertEquals(
        "1969-12-31T23:59:59.999Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1, zoneId, "ms"));
    Assert.assertEquals(
        "1969-12-31T23:59:59.999999Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1, zoneId, "us"));
    Assert.assertEquals(
        "1969-12-31T23:59:59.999999999Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1, zoneId, "ns"));
    Assert.assertEquals(
        "1969-12-31T23:59:59.000Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1000, zoneId, "ms"));
    Assert.assertEquals(
        "1969-12-31T23:59:59.000000Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1000_000, zoneId, "us"));
    Assert.assertEquals(
        "1969-12-31T23:59:59.000000000Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1000_000_000L, zoneId, "ns"));
    Assert.assertEquals(
        "1970-01-01T00:00:00.001Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, 1, zoneId, "ms"));
    Assert.assertEquals(
        "1970-01-01T00:00:00.000001Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, 1, zoneId, "us"));
    Assert.assertEquals(
        "1970-01-01T00:00:00.000000001Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, 1, zoneId, "ns"));

    zoneId = ZoneId.of("+0800");
    Assert.assertEquals(
        "1970-01-01T07:59:59.999+08:00",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1, zoneId, "ms"));

    zoneId = ZoneId.of("-05:00");
    Assert.assertEquals(
        "2026-12-03T22:33:17.083-05:00",
        RpcUtils.formatDatetime(RpcUtils.DEFAULT_TIME_FORMAT, "ms", 1796355197083L, zoneId));
    Assert.assertEquals(
        "2026-12-03T22:33:17.083",
        RpcUtils.parseLongToDateWithPrecision(
            DateTimeFormatter.ISO_LOCAL_DATE_TIME, 1796355197083L, zoneId, "ms"));
    Assert.assertEquals(
        "1969-12-31T18:59:30.000-05:00:30",
        RpcUtils.formatDatetime("iso8601", "ms", 0, ZoneId.of("-05:00:30")));

    // a negative offset must also be kept at the end of the rendered string
    zoneId = ZoneId.of("-0600");
    Assert.assertEquals(
        "1969-12-31T17:59:59.999-06:00",
        RpcUtils.parseLongToDateWithPrecision(formatter, -1, zoneId, "ms"));
    Assert.assertEquals(
        "1969-12-31T18:00:00.001-06:00",
        RpcUtils.parseLongToDateWithPrecision(formatter, 1, zoneId, "ms"));
    zoneId = ZoneId.of("America/Chicago");
    Assert.assertEquals(
        "2026-12-05T19:29:46.374-06:00",
        RpcUtils.parseLongToDateWithPrecision(
            formatter, Instant.parse("2026-12-06T01:29:46.374Z").toEpochMilli(), zoneId, "ms"));

    // a whole-minute timestamp keeps its zero seconds in the rendered value
    Assert.assertEquals(
        "2026-12-04T00:00:00.000Z",
        RpcUtils.parseLongToDateWithPrecision(formatter, 1796342400000L, ZoneId.of("UTC"), "ms"));
  }

  @Test
  public void customTimeFormatUsesTimestampPrecision() {
    ZoneId utc = ZoneId.of("UTC");
    String pattern = "yyyy-MM-dd HH:mm:ss.SSSSSSSSS";
    Assert.assertEquals(
        "1970-01-01 00:00:01.123000000", RpcUtils.formatDatetime(pattern, "ms", 1_123L, utc));
    Assert.assertEquals(
        "1970-01-01 00:00:01.123456000", RpcUtils.formatDatetime(pattern, "us", 1_123_456L, utc));
    Assert.assertEquals(
        "1970-01-01 00:00:01.123456789",
        RpcUtils.formatDatetime(pattern, "ns", 1_123_456_789L, utc));
    Assert.assertEquals(
        "1969-12-31 23:59:59.999999999", RpcUtils.formatDatetime(pattern, "ns", -1L, utc));
  }

  @Test
  public void customTimeFormatRespectsTimeZoneAndOmittedFraction() {
    Assert.assertEquals(
        "1970-01-01 08:00:01",
        RpcUtils.formatDatetime("yyyy-MM-dd HH:mm:ss", "us", 1_123_456L, ZoneId.of("+08:00")));
  }

  @Test
  public void customFormatEndingInHourAndMinuteKeepsFractionAtEnd() {
    Assert.assertEquals(
        "2026-12-04-11:33.083",
        RpcUtils.parseLongToDateWithPrecision(
            DateTimeFormatter.ofPattern("yyyy-MM-dd-HH:mm"),
            1796355197083L,
            ZoneId.of("Asia/Shanghai"),
            "ms"));
  }

  @Test
  public void testIsSetSqlDialect() {
    Assert.assertTrue(RpcUtils.isSetSqlDialect("set sql_dialect=table"));
    Assert.assertTrue(RpcUtils.isSetSqlDialect("set sql_dialect =table"));
    Assert.assertTrue(RpcUtils.isSetSqlDialect("set sql_dialect  =table"));
    Assert.assertTrue(RpcUtils.isSetSqlDialect("set  sql_dialect =table"));
    Assert.assertFalse(RpcUtils.isSetSqlDialect("setsql_dialect =table"));
    Assert.assertFalse(RpcUtils.isSetSqlDialect("set           sql_dia"));
  }

  @Test
  public void testVerifySuccessListAllowsSuccessfulStatuses() throws BatchExecutionException {
    RpcUtils.verifySuccess(
        Arrays.asList(
            RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS),
            RpcUtils.getStatus(TSStatusCode.REDIRECTION_RECOMMEND)));
  }

  @Test
  public void testVerifySuccessListThrowsOnFailure() {
    TSStatus failedStatus = RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, "failed");

    try {
      RpcUtils.verifySuccess(Collections.singletonList(failedStatus));
      Assert.fail("Expected BatchExecutionException");
    } catch (BatchExecutionException e) {
      Assert.assertEquals(Collections.singletonList(failedStatus), e.getStatusList());
      Assert.assertTrue(e.getMessage().contains("failed"));
    }
  }

  @Test
  public void testSslProtocolNormalization() {
    Assert.assertEquals("TLS", RpcSslUtils.normalizeProtocol(null));
    Assert.assertEquals("TLSv1.3", RpcSslUtils.normalizeProtocol(" TLSv1.3 "));
    Assert.assertEquals("ProviderProtocol", RpcSslUtils.normalizeProtocol(" ProviderProtocol "));
  }

  @Test
  public void testSslProtocolResolution() {
    String originProtocol = RpcSslUtils.getProtocol();
    try {
      RpcSslUtils.configure("ConfiguredProtocol");

      Assert.assertEquals("ConfiguredProtocol", RpcSslUtils.resolveProtocol(null));
      Assert.assertEquals("ConfiguredProtocol", RpcSslUtils.resolveProtocol(" "));
      Assert.assertEquals("ExplicitProtocol", RpcSslUtils.resolveProtocol(" ExplicitProtocol "));
    } finally {
      RpcSslUtils.configure(originProtocol);
    }
  }

  @Test
  public void testSslServerSocketEnabledProtocols() throws Exception {
    KeyStore keyStore = KeyStore.getInstance("JKS");
    keyStore.load(null, null);
    ByteArrayOutputStream keyStoreBytes = new ByteArrayOutputStream();
    keyStore.store(keyStoreBytes, new char[0]);

    String originalProtocol = RpcSslUtils.getProtocol();
    String[][] cases = {
      {"TLSv1.2", "TLSv1.2"},
      {"tlsv1.2", "TLSv1.2"},
      {"TlsV1.2", "TLSv1.2"},
      {" TLSV1.2 ", "TLSv1.2"},
      {"TLSv1.3", "TLSv1.3"},
      {"tlsv1.3", "TLSv1.3"},
      {"TLSV1.3", "TLSv1.3"},
      {" tLsV1.3 ", "TLSv1.3"},
      {"TLS", null},
      {"SSL", null},
      {"tls", null},
      {"ssl", null}
    };
    try {
      for (String[] testCase : cases) {
        String sslProtocol = testCase[0];
        RpcSslUtils.configure(sslProtocol);
        TSSLTransportFactory.TSSLTransportParameters params =
            RpcSslUtils.createTSSLTransportParameters();
        params.setKeyStore(
            new ByteArrayInputStream(keyStoreBytes.toByteArray()),
            "",
            KeyManagerFactory.getDefaultAlgorithm(),
            "JKS");
        try (TServerSocket transport =
            RpcSslUtils.createServerSocket(0, 0, InetAddress.getLoopbackAddress(), params)) {
          SSLServerSocket serverSocket = (SSLServerSocket) transport.getServerSocket();
          if (testCase[1] == null) {
            SSLContext context = SSLContext.getInstance(sslProtocol);
            context.init(null, null, null);
            try (SSLServerSocket defaultSocket =
                (SSLServerSocket) context.getServerSocketFactory().createServerSocket()) {
              Assert.assertArrayEquals(
                  sslProtocol,
                  defaultSocket.getEnabledProtocols(),
                  serverSocket.getEnabledProtocols());
            }
          } else {
            Assert.assertArrayEquals(
                sslProtocol, new String[] {testCase[1]}, serverSocket.getEnabledProtocols());
          }
        }
      }
    } finally {
      RpcSslUtils.configure(originalProtocol);
    }
  }

  @Test
  public void convertToTimestampKeepsPreEpochFractions() {
    // 1.5 seconds before the epoch in each precision
    Assert.assertEquals(new Timestamp(-1_500L), RpcUtils.convertToTimestamp(-1_500L, 1_000));
    Assert.assertEquals(
        new Timestamp(-1_500L), RpcUtils.convertToTimestamp(-1_500_000L, 1_000_000));
    Assert.assertEquals(
        new Timestamp(-1_500L), RpcUtils.convertToTimestamp(-1_500_000_000L, 1_000_000_000));

    // 1 ns before the epoch: the second before it, plus 999,999,999 ns
    Timestamp oneNanoBeforeEpoch = new Timestamp(-1_000L);
    oneNanoBeforeEpoch.setNanos(999_999_999);
    Assert.assertEquals(oneNanoBeforeEpoch, RpcUtils.convertToTimestamp(-1L, 1_000_000_000));

    // Whole seconds and post-epoch values are unaffected
    Assert.assertEquals(new Timestamp(-2_000L), RpcUtils.convertToTimestamp(-2_000L, 1_000));
    Assert.assertEquals(new Timestamp(1_500L), RpcUtils.convertToTimestamp(1_500L, 1_000));
  }

  @Test
  public void splitTimeIntoFlooredSecondsAndNonNegativeNanos() {
    Assert.assertEquals(-2_000L, RpcUtils.getMilliSecond(-1_500L, 1_000));
    Assert.assertEquals(500_000_000, RpcUtils.getNanoSecond(-1_500L, 1_000));
    Assert.assertEquals(1_000L, RpcUtils.getMilliSecond(1_500L, 1_000));
    Assert.assertEquals(500_000_000, RpcUtils.getNanoSecond(1_500L, 1_000));
  }
}
