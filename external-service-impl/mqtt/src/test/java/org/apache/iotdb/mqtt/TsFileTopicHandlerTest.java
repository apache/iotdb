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
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;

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
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class TsFileTopicHandlerTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private String[] originalListeningDirs;
  private boolean originalListeningEnable;
  private File pendingDir;
  private File incomingDir;

  @Before
  public void setUp() throws Exception {
    originalListeningDirs = config.getLoadActiveListeningDirs();
    originalListeningEnable = config.getLoadActiveListeningEnable();
    pendingDir = temporaryFolder.newFolder("pending");
    incomingDir = temporaryFolder.newFolder("incoming");
    config.setLoadActiveListeningDirs(new String[] {pendingDir.getAbsolutePath()});
    config.setLoadActiveListeningEnable(true);
    LoadUtil.updateLoadDiskSelector();
  }

  @After
  public void tearDown() {
    config.setLoadActiveListeningDirs(originalListeningDirs);
    config.setLoadActiveListeningEnable(originalListeningEnable);
    LoadUtil.updateLoadDiskSelector();
  }

  @Test
  public void matchesOnlyPrefixAndBelow() {
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", incomingDir);
    Assert.assertTrue(handler.matches("tsfile"));
    Assert.assertTrue(handler.matches("tsfile/root.plc.d1/k"));
    Assert.assertFalse(handler.matches("tsfiles/x"));
    Assert.assertFalse(handler.matches("json/tsfile"));
    Assert.assertFalse(handler.matches(""));

    final TsFileTopicHandler off = new TsFileTopicHandler("", incomingDir);
    Assert.assertFalse(off.matches("tsfile/root.plc.d1/k"));
    Assert.assertFalse(off.matches(""));
  }

  @Test
  public void handOverPublishesFileUnderUserDirectory() throws Exception {
    final byte[] payload = singleSeriesTsFile("root.plc.d1");
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", incomingDir);

    Assert.assertTrue(
        handler.handOver(
            "plc1", "writer", "tsfile/root.plc.d1/k", Unpooled.wrappedBuffer(payload)));

    final List<File> published = tsFilesBelow(pendingDir);
    Assert.assertEquals(1, published.size());
    Assert.assertEquals(
        "writer",
        ActiveLoadPathHelper.parseAttributes(published.get(0), pendingDir)
            .get(ActiveLoadPathHelper.USER_KEY));
    Assert.assertArrayEquals(payload, Files.readAllBytes(published.get(0).toPath()));
    Assert.assertTrue(tsFilesBelow(incomingDir).isEmpty());
  }

  @Test
  public void handOverRejectsNonTsFile() throws Exception {
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", incomingDir);

    Assert.assertFalse(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/x",
            Unpooled.wrappedBuffer(
                "{\"device\":\"root.sg.d1\"}".getBytes(StandardCharsets.UTF_8))));

    Assert.assertTrue(tsFilesBelow(pendingDir).isEmpty());
    Assert.assertTrue(tsFilesBelow(incomingDir).isEmpty());
  }

  @Test
  public void handOverDropsWhenAutoLoadDisabled() throws Exception {
    config.setLoadActiveListeningEnable(false);
    final TsFileTopicHandler handler = new TsFileTopicHandler("tsfile", incomingDir);

    Assert.assertFalse(
        handler.handOver(
            "plc1",
            "writer",
            "tsfile/root.plc.d1/k",
            Unpooled.wrappedBuffer(singleSeriesTsFile("root.plc.d1"))));

    Assert.assertTrue(tsFilesBelow(pendingDir).isEmpty());
    Assert.assertTrue(tsFilesBelow(incomingDir).isEmpty());
  }

  @Test
  public void incomingFileNameIsSanitised() {
    Assert.assertEquals(
        "___a_b_c-5-7.tsfile", TsFileTopicHandler.incomingFileName("../a b/c", 5, 7));

    final String longId = Stream.generate(() -> "x").limit(100).collect(Collectors.joining());
    final String name = TsFileTopicHandler.incomingFileName(longId, 5, 7);
    Assert.assertEquals(longId.substring(0, 64) + "-5-7.tsfile", name);
  }

  @Test
  public void defaultIncomingDirIsNextToFirstPendingDir() {
    Assert.assertEquals(
        new File(pendingDir.getParentFile(), "mqtt-incoming"),
        TsFileTopicHandler.defaultIncomingDir(new String[] {pendingDir.getAbsolutePath()}));
  }

  @Test
  public void constructorRemovesLeftoverIncomingFiles() throws Exception {
    final File leftover = new File(incomingDir, "plc1-1-1.tsfile");
    Files.write(leftover.toPath(), new byte[] {1, 2, 3});

    new TsFileTopicHandler("tsfile", incomingDir);

    Assert.assertFalse(leftover.exists());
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
    try (Stream<Path> paths = Files.walk(dir.toPath())) {
      return paths
          .map(Path::toFile)
          .filter(f -> f.isFile() && f.getName().endsWith(".tsfile"))
          .collect(Collectors.toList());
    }
  }
}
