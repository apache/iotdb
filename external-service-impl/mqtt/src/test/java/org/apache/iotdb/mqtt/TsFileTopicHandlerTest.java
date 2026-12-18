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

package org.apache.iotdb.mqtt;

import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.config.LoadTsFileConfigurator;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.mqtt.TsFileTopicHandler.PayloadKind;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.DoubleDataPoint;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class TsFileTopicHandlerTest {

  private static final long OFF = -1;

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private String[] originalListeningDirs;
  private boolean originalListeningEnable;
  private File pendingDir;
  private File stagingDir;

  @Before
  public void setUp() throws Exception {
    originalListeningDirs = config.getLoadActiveListeningDirs();
    originalListeningEnable = config.getLoadActiveListeningEnable();
    pendingDir = temporaryFolder.newFolder("load", "pending");
    stagingDir = new File(pendingDir.getParentFile(), TsFileTopicHandler.STAGING_DIR_NAME);
    useListeningDir(pendingDir);
    config.setLoadActiveListeningEnable(true);
  }

  @After
  public void tearDown() {
    config.setLoadActiveListeningDirs(originalListeningDirs);
    config.setLoadActiveListeningEnable(originalListeningEnable);
    LoadUtil.updateLoadDiskSelector();
  }

  @Test
  public void matchesOnlyPrefixAndBelow() {
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);
    Assert.assertTrue(handler.matches("tsfile"));
    Assert.assertTrue(handler.matches("tsfile/root.plc.d1/k"));
    Assert.assertFalse(handler.matches("tsfiles/x"));
    Assert.assertFalse(handler.matches("json/tsfile"));
    Assert.assertFalse(handler.matches(""));

    final TsFileTopicHandler off = new TsFileTopicHandler("", OFF);
    Assert.assertFalse(off.matches("tsfile/root.plc.d1/k"));
    Assert.assertFalse(off.matches(""));
  }

  @Test
  public void prefixIsNormalised() {
    Assert.assertEquals("", TsFileTopicHandler.normalizeTopicPrefix(null));
    Assert.assertEquals("", TsFileTopicHandler.normalizeTopicPrefix("  "));
    Assert.assertEquals("tsfile", TsFileTopicHandler.normalizeTopicPrefix(" tsfile "));
    Assert.assertEquals("plant/tsfile", TsFileTopicHandler.normalizeTopicPrefix("plant/tsfile/"));

    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile/", OFF);
    Assert.assertEquals("tsfile", handler.getTopicPrefix());
    Assert.assertTrue(handler.matches("tsfile"));
    Assert.assertTrue(handler.matches("tsfile/root.slash.d1/k"));
  }

  @Test
  public void prefixWithWildcardOrEmptyLevelIsRejected() {
    for (final String prefix :
        new String[] {"+", "tsfile/+", "tsfile/#", "#", "ts+file", "a//b", "/tsfile", "/", "a//"}) {
      try {
        new TsFileTopicHandler(prefix, OFF);
        Assert.fail("prefix '" + prefix + "' must be rejected");
      } catch (final IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("mqtt_tsfile_topic_prefix"));
      }
    }
  }

  @Test
  public void topicsWithDollarLevelBelowPrefixAreReserved() throws Exception {
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);
    Assert.assertTrue(handler.matches("tsfile/$split/1"));
    Assert.assertTrue(handler.isReserved("tsfile/$split/1"));
    Assert.assertTrue(handler.isReserved("tsfile/$"));
    Assert.assertFalse(handler.isReserved("tsfile"));
    Assert.assertFalse(handler.isReserved("tsfile/root.plc.d1/$k"));
    Assert.assertFalse(handler.isReserved("other/$x"));

    Assert.assertFalse(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/$split/1",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d1"))));
    assertNothingStagedOrPending();

    // Only the first level below the prefix is reserved; deeper levels are ignored.
    Assert.assertTrue(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/root.plc.d1/$k",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d1"))));
    Assert.assertEquals(1, tsFilesBelow(pendingDir).size());
  }

  @Test
  public void handOverPublishesFileUnderUserDirectory() throws Exception {
    final byte[] payload = singleSeriesTsFile("root.plc.d1");
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);

    Assert.assertTrue(
        handler.handOver(
            "plc1", "writer", "tsfile/root.plc.d1/k", Unpooled.wrappedBuffer(payload)));

    final List<File> published = tsFilesBelow(pendingDir);
    Assert.assertEquals(1, published.size());
    final Map<String, String> attributes =
        ActiveLoadPathHelper.parseAttributes(published.get(0), pendingDir);
    Assert.assertEquals("writer", attributes.get(ActiveLoadPathHelper.USER_KEY));
    Assert.assertFalse(
        attributes.containsKey(LoadTsFileConfigurator.TABLET_CONVERSION_THRESHOLD_KEY));
    Assert.assertTrue(TsFileTopicHandler.isStagingFileName(published.get(0).getName()));
    Assert.assertArrayEquals(payload, Files.readAllBytes(published.get(0).toPath()));
    Assert.assertTrue(tsFilesBelow(stagingDir).isEmpty());
  }

  @Test
  public void handOverWritesOnlyTheReadableBytes() throws Exception {
    final byte[] payload = singleSeriesTsFile("root.plc.d1");
    final ByteBuf buffer = Unpooled.buffer(payload.length + 8);
    buffer.writeBytes(new byte[] {1, 2, 3, 4});
    buffer.writeBytes(payload);
    buffer.writeBytes(new byte[] {5, 6, 7, 8});
    buffer.readerIndex(4);
    buffer.writerIndex(4 + payload.length);
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);

    Assert.assertTrue(handler.handOver("plc1", "writer", "tsfile", buffer));

    final List<File> published = tsFilesBelow(pendingDir);
    Assert.assertEquals(1, published.size());
    Assert.assertArrayEquals(payload, Files.readAllBytes(published.get(0).toPath()));
    Assert.assertEquals(4, buffer.readerIndex());
  }

  @Test
  public void handOverPassesTabletConversionThreshold() throws Exception {
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", 1048576);

    Assert.assertTrue(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/root.plc.d1/k",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d1"))));

    final List<File> published = tsFilesBelow(pendingDir);
    Assert.assertEquals(1, published.size());
    final Map<String, String> attributes =
        ActiveLoadPathHelper.parseAttributes(published.get(0), pendingDir);
    Assert.assertEquals("writer", attributes.get(ActiveLoadPathHelper.USER_KEY));
    Assert.assertEquals(
        "1048576", attributes.get(LoadTsFileConfigurator.TABLET_CONVERSION_THRESHOLD_KEY));
  }

  /** Payload contract, first half: a payload starting with the magic must be a complete TsFile. */
  @Test
  public void payloadWithMagicMustBeCompleteTsFile() throws Exception {
    final byte[] tsFile = singleSeriesTsFile("root.plc.d1");
    Assert.assertEquals(
        PayloadKind.COMPLETE_TSFILE,
        TsFileTopicHandler.classifyPayload(Unpooled.wrappedBuffer(tsFile)));

    final byte[] headOnly = Arrays.copyOf(tsFile, tsFile.length / 2);
    final byte[] magicOnly = "TsFile".getBytes(StandardCharsets.UTF_8);
    final byte[] twoMagics = "TsFileTsFile".getBytes(StandardCharsets.UTF_8);
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);
    for (final byte[] payload : new byte[][] {headOnly, magicOnly, twoMagics}) {
      Assert.assertEquals(
          PayloadKind.INCOMPLETE_TSFILE,
          TsFileTopicHandler.classifyPayload(Unpooled.wrappedBuffer(payload)));
      Assert.assertFalse(
          handler.handOver("plc1", "writer", "tsfile/x", Unpooled.wrappedBuffer(payload)));
    }
    assertNothingStagedOrPending();
  }

  /** Payload contract, second half: a payload without the magic is reserved and rejected. */
  @Test
  public void payloadWithoutMagicIsReservedAndRejected() throws Exception {
    final byte[] tsFile = singleSeriesTsFile("root.plc.d1");
    final byte[] tailOnly = Arrays.copyOfRange(tsFile, tsFile.length / 2, tsFile.length);
    final byte[] json = "{\"device\":\"root.sg.d1\"}".getBytes(StandardCharsets.UTF_8);
    final byte[] shortPayload = "TsF".getBytes(StandardCharsets.UTF_8);
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);
    for (final byte[] payload : new byte[][] {tailOnly, json, shortPayload, new byte[0]}) {
      Assert.assertEquals(
          PayloadKind.RESERVED,
          TsFileTopicHandler.classifyPayload(Unpooled.wrappedBuffer(payload)));
      Assert.assertFalse(
          handler.handOver("plc1", "writer", "tsfile/x", Unpooled.wrappedBuffer(payload)));
    }
    assertNothingStagedOrPending();
  }

  @Test
  public void handOverDropsWhenAutoLoadDisabled() throws Exception {
    config.setLoadActiveListeningEnable(false);
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);

    Assert.assertFalse(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/root.plc.d1/k",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d1"))));

    assertNothingStagedOrPending();
  }

  /**
   * A reload of load_active_listening_dirs from A to B is followed without restarting MQTT: the
   * handler built while A was active stages and publishes under B once A is unavailable.
   */
  @Test
  public void handOverFollowsReloadedListeningDirs() throws Exception {
    final File dirA = temporaryFolder.newFolder("a", "pending");
    final File dirB = temporaryFolder.newFolder("b", "pending");
    useListeningDir(dirA);
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", OFF);

    Assert.assertTrue(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/root.plc.d1/k",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d1"))));
    Assert.assertEquals(1, tsFilesBelow(dirA).size());

    // Switch to B, as the active load scanner does on a hot reload, and make A unavailable: its
    // parent becomes a regular file, so nothing can be created below it.
    useListeningDir(dirB);
    final File parentA = dirA.getParentFile();
    deleteRecursively(parentA);
    Files.write(parentA.toPath(), new byte[] {0});

    Assert.assertTrue(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/root.plc.d2/k",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d2"))));
    final List<File> published = tsFilesBelow(dirB);
    Assert.assertEquals(1, published.size());
    Assert.assertEquals(
        "writer",
        ActiveLoadPathHelper.parseAttributes(published.get(0), dirB)
            .get(ActiveLoadPathHelper.USER_KEY));
  }

  @Test
  public void stagingFileNameIsSanitisedAndRecognised() {
    Assert.assertEquals(
        "mqtt-___a_b_c-5-7.tsfile", TsFileTopicHandler.stagingFileName("../a b/c", 5, 7));

    final String longId = Stream.generate(() -> "x").limit(100).collect(Collectors.joining());
    final String name = TsFileTopicHandler.stagingFileName(longId, 5, 7);
    Assert.assertEquals("mqtt-" + longId.substring(0, 64) + "-5-7.tsfile", name);

    Assert.assertTrue(TsFileTopicHandler.isStagingFileName(name));
    Assert.assertTrue(
        TsFileTopicHandler.isStagingFileName(TsFileTopicHandler.stagingFileName("plc-1", 5, 7)));
    Assert.assertTrue(
        TsFileTopicHandler.isStagingFileName(TsFileTopicHandler.stagingFileName(null, 5, 7)));
    Assert.assertFalse(TsFileTopicHandler.isStagingFileName("archive.tsfile"));
    Assert.assertFalse(TsFileTopicHandler.isStagingFileName("plc1-1-1.tsfile"));
    Assert.assertFalse(TsFileTopicHandler.isStagingFileName("mqtt-plc1-1-1.tsfile.resource"));
  }

  @Test
  public void stagingDirIsNextToActiveLoadDir() {
    Assert.assertEquals(
        new File(pendingDir.getParentFile(), "mqtt-tsfile-staging"),
        TsFileTopicHandler.stagingDirFor(pendingDir));
  }

  /** Startup removes a genuine leftover staging file but keeps an unrelated TsFile next to it. */
  @Test
  public void constructorRemovesOnlyStagingLeftovers() throws Exception {
    Files.createDirectories(stagingDir.toPath());
    final File leftover = new File(stagingDir, TsFileTopicHandler.stagingFileName("plc1", 1, 1));
    final File unrelated = new File(stagingDir, "archive.tsfile");
    Files.write(leftover.toPath(), new byte[] {1, 2, 3});
    Files.write(unrelated.toPath(), new byte[] {4, 5, 6});

    new TsFileTopicHandler("tsfile", OFF);

    Assert.assertFalse(leftover.exists());
    Assert.assertTrue(unrelated.exists());
  }

  /** With the prefix empty (the default), the handler is off and touches no file at all. */
  @Test
  public void constructorWithEmptyPrefixRemovesNothing() throws Exception {
    Files.createDirectories(stagingDir.toPath());
    final File leftover = new File(stagingDir, TsFileTopicHandler.stagingFileName("plc1", 1, 1));
    final File unrelated = new File(stagingDir, "archive.tsfile");
    Files.write(leftover.toPath(), new byte[] {1, 2, 3});
    Files.write(unrelated.toPath(), new byte[] {4, 5, 6});

    final TsFileTopicHandler off = new TsFileTopicHandler("", OFF);

    Assert.assertFalse(off.matches("tsfile"));
    Assert.assertTrue(leftover.exists());
    Assert.assertTrue(unrelated.exists());
  }

  private void useListeningDir(final File dir) {
    config.setLoadActiveListeningDirs(new String[] {dir.getAbsolutePath()});
    LoadUtil.updateLoadDiskSelector();
  }

  private void assertNothingStagedOrPending() throws Exception {
    Assert.assertTrue(tsFilesBelow(pendingDir).isEmpty());
    Assert.assertTrue(tsFilesBelow(stagingDir).isEmpty());
  }

  /** One device, one DOUBLE measurement k, three samples: the shape a PLC writer produces. */
  private byte[] singleSeriesTsFile(final String device) throws Exception {
    final File file = temporaryFolder.newFile();
    Files.delete(file.toPath());
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries(
          device, new MeasurementSchema("k", TSDataType.DOUBLE, TSEncoding.GORILLA));
      for (int i = 0; i < 3; i++) {
        final TSRecord record = new TSRecord(device, 1000L + 100L * i);
        record.addTuple(new DoubleDataPoint("k", i + 1.0));
        writer.writeRecord(record);
      }
    }
    return Files.readAllBytes(file.toPath());
  }

  private static List<File> tsFilesBelow(final File dir) throws Exception {
    if (!dir.exists()) {
      return Collections.emptyList();
    }
    try (Stream<Path> paths = Files.walk(dir.toPath())) {
      return paths
          .map(Path::toFile)
          .filter(f -> f.isFile() && f.getName().endsWith(".tsfile"))
          .collect(Collectors.toList());
    }
  }

  private static void deleteRecursively(final File file) throws Exception {
    try (Stream<Path> paths = Files.walk(file.toPath())) {
      for (final Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
        Files.delete(path);
      }
    }
  }
}
