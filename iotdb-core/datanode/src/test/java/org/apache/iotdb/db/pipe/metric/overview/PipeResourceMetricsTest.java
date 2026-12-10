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

package org.apache.iotdb.db.pipe.metric.overview;

import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.pipe.metric.overview.PipeResourceMetrics.TsFileParserAdmissionRejectReason;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.awaitility.Awaitility;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PipeResourceMetricsTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testPendingTsFileSizeCountsTsFilesAcrossDataDirectories() throws Exception {
    final File dataDir1 = temporaryFolder.newFolder("data1");
    final File dataDir2 = temporaryFolder.newFolder("data2");
    final Path tsFileDir1 = Path.of(dataDir1.getAbsolutePath(), "pipe", "tsfile", "pipeA");
    final Path tsFileDir2 =
        Path.of(dataDir2.getAbsolutePath(), "pipe", "tsfile", "pipeB", "nested");
    Files.createDirectories(tsFileDir1);
    Files.createDirectories(tsFileDir2);
    Files.write(tsFileDir1.resolve("first" + TsFileConstant.TSFILE_SUFFIX), new byte[11]);
    Files.write(tsFileDir1.resolve("second" + TsFileConstant.TSFILE_SUFFIX), new byte[13]);
    Files.write(tsFileDir1.resolve("first.resource"), new byte[101]);
    Files.write(tsFileDir2.resolve("third" + TsFileConstant.TSFILE_SUFFIX), new byte[17]);
    Files.write(
        Path.of(dataDir1.getAbsolutePath(), "outside" + TsFileConstant.TSFILE_SUFFIX),
        new byte[103]);

    assertEquals(
        41L,
        PipeResourceMetrics.calculatePendingTsFileSize(
            new String[] {dataDir1.getAbsolutePath(), dataDir2.getAbsolutePath()},
            "pipe",
            "tsfile"));
  }

  @Test
  public void testPendingTsFileSizeDeduplicatesAliasedDataDirectories() throws Exception {
    final File dataDir = temporaryFolder.newFolder("data");
    final Path tsFileDir = Path.of(dataDir.getAbsolutePath(), "pipe", "tsfile", "pipeA");
    Files.createDirectories(tsFileDir);
    Files.write(tsFileDir.resolve("first" + TsFileConstant.TSFILE_SUFFIX), new byte[11]);
    final String aliasedDataDir =
        dataDir.toPath().getParent().resolve(".").resolve(dataDir.getName()).toString();

    assertEquals(
        11L,
        PipeResourceMetrics.calculatePendingTsFileSize(
            new String[] {dataDir.getAbsolutePath(), aliasedDataDir}, "pipe", "tsfile"));
  }

  @Test
  public void testPendingTsFileSizeRefreshRunsAsynchronously() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String[][] originalTierDataDirs = config.getTierDataDirs();
    final File dataDir = temporaryFolder.newFolder("async-data");
    final Path pendingTsFileDir =
        dataDir
            .toPath()
            .resolve(PipeConfig.getInstance().getPipeHardlinkBaseDirName())
            .resolve(PipeConfig.getInstance().getPipeHardlinkTsFileDirName());
    Files.createDirectories(pendingTsFileDir);
    Files.write(pendingTsFileDir.resolve("pending" + TsFileConstant.TSFILE_SUFFIX), new byte[11]);

    try {
      config.setTierDataDirs(new String[][] {{dataDir.getAbsolutePath()}});
      final Constructor<PipeResourceMetrics> constructor =
          PipeResourceMetrics.class.getDeclaredConstructor();
      constructor.setAccessible(true);
      final PipeResourceMetrics metrics = constructor.newInstance();
      final Method getPendingTsFileSize =
          PipeResourceMetrics.class.getDeclaredMethod("getPendingTsFileSize");
      getPendingTsFileSize.setAccessible(true);

      assertEquals(0L, (long) getPendingTsFileSize.invoke(metrics));
      Awaitility.await()
          .atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertEquals(11L, (long) getPendingTsFileSize.invoke(metrics)));
    } finally {
      config.setTierDataDirs(originalTierDataDirs);
    }
  }

  @Test
  public void testAdmissionRejectReasonsAreBoundAndRemoved() throws Exception {
    final AbstractMetricService service = mock(AbstractMetricService.class);
    final Constructor<PipeResourceMetrics> constructor =
        PipeResourceMetrics.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    final PipeResourceMetrics metrics = constructor.newInstance();
    final Counter cap = mock(Counter.class);
    final Counter memory = mock(Counter.class);
    final Counter fairness = mock(Counter.class);
    final String name = Metric.PIPE_TSFILE_PARSER_ADMISSION_REJECT.toString();
    final Counter aggregate = mock(Counter.class);
    when(service.getOrCreateCounter(name, MetricLevel.IMPORTANT)).thenReturn(aggregate);
    final String reasonMetricName = Metric.PIPE_TSFILE_PARSER_ADMISSION_REJECT_REASON.toString();
    when(service.getOrCreateCounter(
            reasonMetricName, MetricLevel.IMPORTANT, Tag.REASON.toString(), "cap"))
        .thenReturn(cap);
    when(service.getOrCreateCounter(
            reasonMetricName, MetricLevel.IMPORTANT, Tag.REASON.toString(), "memory"))
        .thenReturn(memory);
    when(service.getOrCreateCounter(
            reasonMetricName, MetricLevel.IMPORTANT, Tag.REASON.toString(), "fairness"))
        .thenReturn(fairness);

    metrics.bindTo(service);
    metrics.recordTsFileParserAdmissionReject(TsFileParserAdmissionRejectReason.CAP);
    metrics.recordTsFileParserAdmissionReject(TsFileParserAdmissionRejectReason.MEMORY);
    metrics.recordTsFileParserAdmissionReject(TsFileParserAdmissionRejectReason.FAIRNESS);
    metrics.unbindFrom(service);
    verify(service).remove(MetricType.COUNTER, name);
    verify(service).remove(MetricType.AUTO_GAUGE, Metric.PIPE_PENDING_TSFILE_SIZE.toString());
    for (final String reason : new String[] {"cap", "memory", "fairness"}) {
      verify(service).remove(MetricType.COUNTER, reasonMetricName, Tag.REASON.toString(), reason);
    }
    // After unbinding, admissions must no longer update detached metric instances.
    metrics.recordTsFileParserAdmissionReject(TsFileParserAdmissionRejectReason.CAP);
    verify(aggregate, times(3)).inc();
    verify(cap, times(1)).inc();
    verify(memory, times(1)).inc();
    verify(fairness, times(1)).inc();
  }
}
