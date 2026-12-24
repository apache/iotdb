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

package org.apache.iotdb.metrics.reporter.prometheus;

import org.apache.iotdb.metrics.config.MetricConfig;
import org.apache.iotdb.metrics.config.MetricConfigDescriptor;
import org.apache.iotdb.metrics.impl.DoNothingAutoGauge;
import org.apache.iotdb.metrics.impl.DoNothingMetricManager;
import org.apache.iotdb.metrics.type.AutoGauge;
import org.apache.iotdb.metrics.type.IMetric;
import org.apache.iotdb.metrics.utils.MetricInfo;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.ratis.thirdparty.io.netty.buffer.ByteBuf;
import org.apache.ratis.thirdparty.io.netty.buffer.UnpooledByteBufAllocator;
import org.apache.ratis.thirdparty.io.netty.channel.epoll.Epoll;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.DoubleSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class PrometheusReporterTest {

  @Test
  public void testRoutingAndAuthentication() throws Exception {
    MetricConfig config = MetricConfigDescriptor.getInstance().getMetricConfig();
    Integer originalPort = config.getPrometheusReporterPort();
    String originalUser = config.getPrometheusReporterUsername();
    String originalPassword = config.getPrometheusReporterPassword();
    PrometheusReporter reporter = new PrometheusReporter(new DoNothingMetricManager());
    try {
      config.setPrometheusReporterPort(0);
      config.setPrometheusReporterUsername(encode("monitor"));
      config.setPrometheusReporterPassword(encode("test:password"));
      assertTrue(reporter.start());
      HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
      URI base = URI.create("http://127.0.0.1:" + reporter.boundPort());
      HttpRequest.Builder request =
          HttpRequest.newBuilder(base.resolve("/metrics")).timeout(Duration.ofSeconds(5));
      HttpResponse.BodyHandler<String> body = HttpResponse.BodyHandlers.ofString();
      HttpResponse<String> challenge = client.send(request.build(), body);
      assertEquals(401, challenge.statusCode());
      assertEquals(
          "Basic realm=\"metrics\"", challenge.headers().firstValue("WWW-Authenticate").orElse(""));
      for (String auth : new String[] {"%", encode("monitor"), encode("monitor:invalid")}) {
        request.setHeader("Authorization", "Basic " + auth);
        assertEquals(401, client.send(request.build(), body).statusCode());
      }
      request.setHeader("Authorization", "Basic " + encode("monitor:test:password"));
      HttpResponse<String> response =
          client.send(request.uri(base.resolve("/metrics?probe=1")).build(), body);
      assertEquals(200, response.statusCode());
      assertEquals("", response.body());
      assertEquals(
          404, client.send(request.uri(base.resolve("/other")).build(), body).statusCode());
      assertEquals(
          404,
          client
              .send(
                  request
                      .uri(base.resolve("/metrics"))
                      .POST(HttpRequest.BodyPublishers.noBody())
                      .build(),
                  body)
              .statusCode());
    } finally {
      reporter.stop();
      config.setPrometheusReporterPort(originalPort);
      config.setPrometheusReporterUsername(originalUser);
      config.setPrometheusReporterPassword(originalPassword);
    }
  }

  @Test
  public void testEarlyRejectionWithExpectContinue() throws Exception {
    try (PrometheusHttpServer server = new PrometheusHttpServer("valid"::equals, () -> "ok")) {
      server.bind(0, null);
      HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
      URI uri = URI.create("http://127.0.0.1:" + server.port() + "/metrics");
      HttpRequest followUp =
          HttpRequest.newBuilder(uri)
              .timeout(Duration.ofSeconds(5))
              .header("Authorization", "valid")
              .build();
      for (String method : new String[] {"POST", "GET"}) {
        HttpRequest request =
            HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(5))
                .expectContinue(true)
                .method(method, HttpRequest.BodyPublishers.ofByteArray(new byte[1024]))
                .build();
        HttpResponse<String> rejected = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals("POST".equals(method) ? 404 : 401, rejected.statusCode());
        HttpResponse<String> next = client.send(followUp, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, next.statusCode());
        assertEquals("ok", next.body());
        assertEquals("close", rejected.headers().firstValue("Connection").orElse(""));
      }
    }
  }

  @Test
  public void testPipelinedScrapesWaitForPreviousResponse() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch first = new CountDownLatch(1);
    CountDownLatch second = new CountDownLatch(1);
    int size = 8 * 1024 * 1024;
    try (PrometheusHttpServer server =
            new PrometheusHttpServer(
                h -> true,
                () -> {
                  int id = calls.incrementAndGet();
                  (id == 1 ? first : second).countDown();
                  return Integer.toString(id).repeat(id == 1 ? size : 1);
                });
        Socket socket = new Socket()) {
      server.bind(0, null);
      socket.setReceiveBufferSize(32768);
      socket.connect(new InetSocketAddress("127.0.0.1", server.port()), 5000);
      socket.setSoTimeout(10000);
      String get = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
      socket.getOutputStream().write(get.repeat(4).getBytes(StandardCharsets.US_ASCII));
      assertTrue(first.await(5, TimeUnit.SECONDS));
      // Leave the first response unread until the server has filled the socket buffers.
      assertFalse(second.await(500, TimeUnit.MILLISECONDS));
      BufferedReader reader =
          new BufferedReader(
              new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
      for (int id = 1; id <= 4; id++) {
        assertEquals("HTTP/1.1 200 OK", reader.readLine());
        while (!reader.readLine().isEmpty()) {
          // Skip response headers.
        }
        int total = 0;
        for (int length; (length = Integer.parseInt(reader.readLine(), 16)) != 0; ) {
          assertEquals(Integer.toString(id).repeat(length), reader.readLine());
          total += length;
        }
        assertEquals("", reader.readLine());
        assertEquals(id == 1 ? size : 1, total);
      }
      assertEquals(4, calls.get());
    }
  }

  @Test
  public void testPipelinedRejectionsPreserveResponseOrder() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    try (PrometheusHttpServer server =
            new PrometheusHttpServer(
                "valid"::equals, () -> Integer.toString(calls.incrementAndGet()));
        Socket socket = new Socket()) {
      server.bind(0, null);
      socket.connect(new InetSocketAddress("127.0.0.1", server.port()), 5000);
      socket.setSoTimeout(5000);
      String get = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n";
      String authorized = get + "Authorization: valid\r\n";
      String requests =
          authorized
              + "\r\n"
              + get
              + "\r\n"
              + "GET /other HTTP/1.1\r\nHost: localhost\r\n\r\n"
              + authorized
              + "Connection: close\r\n\r\n";
      socket.getOutputStream().write(requests.getBytes(StandardCharsets.US_ASCII));
      BufferedReader reader =
          new BufferedReader(
              new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
      List<String> responses = new ArrayList<>();
      for (String line; (line = reader.readLine()) != null; ) {
        if (line.startsWith("HTTP/1.1 ")) {
          responses.add(line);
        }
      }
      assertEquals(
          List.of(
              "HTTP/1.1 200 OK",
              "HTTP/1.1 401 Unauthorized",
              "HTTP/1.1 404 Not Found",
              "HTTP/1.1 200 OK"),
          responses);
      assertEquals(2, calls.get());
    }
  }

  @Test
  public void testSharedWorkersAndStreamingRequests() throws Exception {
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    HttpResponse.BodyHandler<String> body = HttpResponse.BodyHandlers.ofString();
    try (PrometheusHttpServer second =
        new PrometheusHttpServer(h -> true, () -> Thread.currentThread().getName())) {
      HttpRequest.Builder request;
      try (PrometheusHttpServer first = new PrometheusHttpServer(h -> true, () -> "first")) {
        first.bind(0, null);
        second.bind(0, null);
        request =
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + second.port() + "/metrics"))
                .timeout(Duration.ofSeconds(5));
        HttpResponse<String> response =
            client.send(
                request
                    .method("GET", HttpRequest.BodyPublishers.ofString("x".repeat(9000)))
                    .build(),
                body);
        assertEquals(200, response.statusCode());
        boolean useEpoll =
            Boolean.parseBoolean(System.getProperty("reactor.netty.native", "true"))
                && Epoll.isAvailable();
        assertTrue(
            response.body(),
            response
                .body()
                .startsWith(useEpoll ? "prometheus-http-epoll-" : "prometheus-http-nio-"));
      }
      assertEquals(200, client.send(request.GET().build(), body).statusCode());
      assertEquals(
          431,
          client
              .send(request.copy().header("X-Test", "x".repeat(9000)).build(), body)
              .statusCode());
      assertEquals(
          414,
          client
              .send(
                  request
                      .uri(URI.create("http://127.0.0.1:" + second.port() + "/" + "x".repeat(5000)))
                      .build(),
                  body)
              .statusCode());
    }
  }

  @Test
  public void testScrapeFailureReturns500AndRecovers() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    try (PrometheusHttpServer server =
        new PrometheusHttpServer(
            h -> true,
            () -> {
              if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("test scrape failure");
              }
              return "recovered";
            })) {
      server.bind(0, null);
      HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
      HttpRequest request =
          HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/metrics"))
              .timeout(Duration.ofSeconds(5))
              .build();
      HttpResponse<String> error = client.send(request, HttpResponse.BodyHandlers.ofString());
      assertEquals(500, error.statusCode());
      assertEquals("", error.body());
      assertEquals("recovered", client.send(request, HttpResponse.BodyHandlers.ofString()).body());
    }
  }

  @Test
  public void testCloseDrainsLargeResponse() throws Exception {
    String snapshot = "sample 1\n".repeat(1024 * 1024);
    PrometheusHttpServer server = new PrometheusHttpServer(h -> true, () -> snapshot);
    server.bind(0, null);
    try {
      HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
      HttpRequest request =
          HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/metrics"))
              .timeout(Duration.ofSeconds(10))
              .build();
      HttpResponse<InputStream> response =
          client.send(request, HttpResponse.BodyHandlers.ofInputStream());
      try (InputStream body = response.body()) {
        assertEquals(200, response.statusCode());
        FutureTask<Void> closing =
            new FutureTask<>(
                () -> {
                  server.close();
                  return null;
                });
        new Thread(closing, "stop-prometheus").start();
        assertEquals(snapshot, new String(body.readAllBytes(), StandardCharsets.UTF_8));
        closing.get(10, TimeUnit.SECONDS);
      }
    } finally {
      server.close();
    }
  }

  private static String encode(String value) {
    return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testManagedExecutorRecreatedAfterRestart() {
    MetricConfig metricConfig = MetricConfigDescriptor.getInstance().getMetricConfig();
    boolean originalAsyncUpdate = metricConfig.isPrometheusReporterAsyncUpdate();
    Integer originalPort = metricConfig.getPrometheusReporterPort();
    metricConfig.setPrometheusReporterAsyncUpdate(true);
    metricConfig.setPrometheusReporterPort(0);

    AtomicInteger factoryCalls = new AtomicInteger();
    List<ScheduledExecutorService> executors = new ArrayList<>();
    PrometheusReporter reporter =
        new PrometheusReporter(
            new DoNothingMetricManager(),
            () -> {
              factoryCalls.incrementAndGet();
              ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
              executors.add(executor);
              return executor;
            });
    try {
      assertTrue(reporter.start());
      assertEquals(1, factoryCalls.get());
      assertTrue(reporter.stop());
      assertTrue(executors.get(0).isShutdown());

      assertTrue(reporter.start());
      assertEquals(2, factoryCalls.get());
      assertTrue(reporter.stop());
      assertTrue(executors.get(1).isShutdown());
    } finally {
      reporter.stop();
      metricConfig.setPrometheusReporterAsyncUpdate(originalAsyncUpdate);
      metricConfig.setPrometheusReporterPort(originalPort);
      executors.forEach(ScheduledExecutorService::shutdownNow);
    }
  }

  @Test
  public void testFirstRequestWaitsForBackgroundSnapshot() throws Exception {
    assertSerializedScrapes("updateSnapshot", "getMetricsSnapshot", 1);
  }

  @Test
  public void testConcurrentFirstRequestsReuseSnapshot() throws Exception {
    assertSerializedScrapes("getMetricsSnapshot", "getMetricsSnapshot", 1);
  }

  @Test
  public void testBackgroundRefreshWaitsForFirstRequest() throws Exception {
    assertSerializedScrapes("getMetricsSnapshot", "updateSnapshot", 2);
  }

  @Test
  public void testSynchronousScrapeWaitsForFirstRequest() throws Exception {
    assertSerializedScrapes("getMetricsSnapshot", "scrape", 2);
  }

  @Test
  public void testEmptySnapshotBeforeAndAfterMetricRegistration() throws Exception {
    Map<MetricInfo, IMetric> registeredMetrics = new HashMap<>();
    PrometheusReporter reporter =
        new PrometheusReporter(
            new DoNothingMetricManager() {
              @Override
              public Map<MetricInfo, IMetric> getAllMetrics() {
                return registeredMetrics;
              }
            });
    assertEquals("", invoke(reporter, "getMetricsSnapshot"));
    registeredMetrics.put(new MetricInfo(MetricType.AUTO_GAUGE, "sample"), sampleGauge(() -> 1.0));
    String snapshot = (String) invoke(reporter, "getMetricsSnapshot");
    assertTrue(snapshot.contains(" 1.0\n"));
    registeredMetrics.clear();
    assertEquals(snapshot, invoke(reporter, "getMetricsSnapshot"));
    invoke(reporter, "updateSnapshot");
    assertEquals("", invoke(reporter, "getMetricsSnapshot"));
  }

  @Test
  public void testMetricsResponseChunksPreserveContentAndSurrogatePairs() {
    String metrics = "x".repeat(8 * 1024 - 1) + "\uD83D\uDE00" + "y".repeat(8 * 1024 + 1);

    List<String> chunks = new ArrayList<>();
    PrometheusHttpServer.MetricsChunks input = new PrometheusHttpServer.MetricsChunks(metrics);
    while (!input.isEndOfInput()) {
      ByteBuf chunk = input.readChunk(UnpooledByteBufAllocator.DEFAULT);
      try {
        chunks.add(chunk.toString(StandardCharsets.UTF_8));
      } finally {
        chunk.release();
      }
    }

    assertEquals(metrics, String.join("", chunks));
    assertTrue(chunks.stream().allMatch(chunk -> chunk.length() <= 8 * 1024));
    assertEquals(8 * 1024 - 1, chunks.get(0).length());
    assertTrue(chunks.get(1).startsWith("\uD83D\uDE00"));
  }

  @Test
  public void testLargeMetricsSnapshotCanBeScraped() throws Exception {
    MetricConfig metricConfig = MetricConfigDescriptor.getInstance().getMetricConfig();
    boolean originalAsyncUpdate = metricConfig.isPrometheusReporterAsyncUpdate();
    Integer originalPort = metricConfig.getPrometheusReporterPort();
    metricConfig.setPrometheusReporterAsyncUpdate(true);
    metricConfig.setPrometheusReporterPort(0);
    PrometheusReporter reporter = new PrometheusReporter(new DoNothingMetricManager());
    HttpURLConnection connection = null;
    try {
      assertTrue(reporter.start());
      // Also run this regression with -XX:MaxDirectMemorySize=32m: a single response buffer for
      // this snapshot cannot fit, whereas streaming it requires only bounded direct memory.
      String metrics = "x".repeat(8 * 1024 - 1) + "\uD83D\uDE00" + "y".repeat(24 * 1024 * 1024);
      Field snapshotField = PrometheusReporter.class.getDeclaredField("metricsSnapshot");
      snapshotField.setAccessible(true);
      snapshotField.set(reporter, metrics);
      int port = reporter.boundPort();
      connection =
          (HttpURLConnection)
              URI.create("http://127.0.0.1:" + port + "/metrics").toURL().openConnection();
      connection.setConnectTimeout(5_000);
      connection.setReadTimeout(10_000);
      assertEquals(200, connection.getResponseCode());
      try (InputStream response = connection.getInputStream()) {
        assertEquals(metrics, new String(response.readAllBytes(), StandardCharsets.UTF_8));
      }
    } finally {
      if (connection != null) {
        connection.disconnect();
      }
      reporter.stop();
      metricConfig.setPrometheusReporterAsyncUpdate(originalAsyncUpdate);
      metricConfig.setPrometheusReporterPort(originalPort);
    }
  }

  private void assertSerializedScrapes(String firstMethod, String secondMethod, int expectedReads)
      throws Exception {
    CountDownLatch collecting = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger reads = new AtomicInteger();
    DoubleSupplier supplier =
        () -> {
          int value = reads.incrementAndGet();
          if (value == 1) {
            collecting.countDown();
            try {
              assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError(e);
            }
          }
          return value;
        };
    PrometheusReporter reporter =
        new PrometheusReporter(
            new DoNothingMetricManager() {
              @Override
              public Map<MetricInfo, IMetric> getAllMetrics() {
                return Collections.singletonMap(
                    new MetricInfo(MetricType.AUTO_GAUGE, "sample"), sampleGauge(supplier));
              }
            });
    FutureTask<Object> first = new FutureTask<>(() -> invoke(reporter, firstMethod));
    FutureTask<Object> second = new FutureTask<>(() -> invoke(reporter, secondMethod));
    Thread firstThread = new Thread(first, "first-scrape");
    Thread secondThread = new Thread(second, "second-scrape");
    try {
      firstThread.start();
      assertTrue(collecting.await(10, TimeUnit.SECONDS));
      secondThread.start();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (secondThread.getState() != Thread.State.BLOCKED && !second.isDone()) {
        if (System.nanoTime() > deadline) {
          fail("The second scrape did not wait for the active collection");
        }
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
      }
      assertEquals(Thread.State.BLOCKED, secondThread.getState());
      assertEquals(1, reads.get());
      release.countDown();
      first.get(10, TimeUnit.SECONDS);
      second.get(10, TimeUnit.SECONDS);
      String snapshot = (String) invoke(reporter, "getMetricsSnapshot");
      assertTrue(snapshot.endsWith(" " + expectedReads + ".0\n"));
      assertEquals(expectedReads, reads.get());
    } finally {
      release.countDown();
      first.cancel(true);
      second.cancel(true);
      firstThread.join(TimeUnit.SECONDS.toMillis(10));
      secondThread.join(TimeUnit.SECONDS.toMillis(10));
    }
  }

  private static AutoGauge sampleGauge(DoubleSupplier supplier) {
    return new DoNothingAutoGauge() {
      @Override
      public double getValue() {
        return supplier.getAsDouble();
      }
    };
  }

  private static Object invoke(PrometheusReporter reporter, String methodName) throws Exception {
    Method method = PrometheusReporter.class.getDeclaredMethod(methodName);
    method.setAccessible(true);
    return method.invoke(reporter);
  }
}
