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

package org.apache.iotdb.db.storageengine.dataregion.snapshot;

import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.rescon.disk.FolderManager;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({SnapshotFileUtils.class, SnapshotLoader.class, SnapshotTaker.class})
public class SnapshotLinkFallbackTest {
  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Before
  public void rejectHardLinks() {
    PowerMockito.replace(PowerMockito.method(Files.class, "createLink", Path.class, Path.class))
        .with(
            (proxy, method, arguments) -> {
              throw new UnsupportedOperationException("Hard links unsupported");
            });
  }

  @Test
  public void testSnapshotCreationCopiesWhenHardLinksAreUnsupported() throws Exception {
    File snapshot = folder.newFolder("snapshot");
    Path source = folder.newFolder("data").toPath().resolve("sequence/root.sg/0/0/1-1-0-0.tsfile");
    Files.createDirectories(source.getParent());
    Files.write(source, new byte[] {1, 2, 3});
    Path resource = source.resolveSibling(source.getFileName() + TsFileResource.RESOURCE_SUFFIX);
    Files.write(resource, new byte[] {4, 5});
    TsFileResource tsFile = new TsFileResource(source.toFile());
    tsFile.setStatusForTest(TsFileResourceStatus.NORMAL);
    DataRegion region = new DataRegion("root.sg", "0");
    region.getTsFileManager().add(tsFile, true);

    SnapshotTaker taker = new SnapshotTaker(region);
    assertTrue(taker.takeFullSnapshot(snapshot.getAbsolutePath(), false));
    SnapshotLogAnalyzer analyzer =
        new SnapshotLogAnalyzer(new File(snapshot, SnapshotLogger.SNAPSHOT_LOG_NAME));
    try {
      assertTrue(analyzer.isSnapshotComplete());
      assertEquals(2, analyzer.getTotalFileCountInSnapshot());
    } finally {
      analyzer.close();
    }

    Path target = taker.getSnapshotFilePathForTsFile(source.toFile(), snapshot.getName()).toPath();
    Files.delete(source);
    Files.delete(resource);
    assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(target));
    assertArrayEquals(
        new byte[] {4, 5}, Files.readAllBytes(target.resolveSibling(resource.getFileName())));
  }

  @Test
  public void testRecoveryWithoutLogCopiesWhenHardLinksAreUnsupported() throws Exception {
    Path source = folder.newFile("source.tsfile").toPath();
    Files.write(source, new byte[] {1, 2, 3});
    File dataDir = folder.newFolder("data");
    Path resource = folder.newFile("source.tsfile.resource").toPath();
    Files.write(resource, new byte[] {4, 5});
    FolderManager manager = mock(FolderManager.class);
    when(manager.getNextFolder()).thenReturn(dataDir.getAbsolutePath());
    SnapshotLoader loader = new SnapshotLoader(folder.getRoot().toString(), "root.sg", "0");
    String suffix = "sequence/root.sg/0/0";
    Whitebox.invokeMethod(
        loader,
        "createLinksFromSnapshotToSourceDir",
        suffix,
        new File[] {source.toFile(), resource.toFile()},
        manager);
    Files.delete(source);
    Files.delete(resource);
    Path restored = dataDir.toPath().resolve(suffix);
    assertArrayEquals(
        new byte[] {1, 2, 3}, Files.readAllBytes(restored.resolve(source.getFileName())));
    assertArrayEquals(
        new byte[] {4, 5}, Files.readAllBytes(restored.resolve(resource.getFileName())));
    verify(manager).getNextFolder();
  }

  @Test
  public void testRecoveryWithLogCopiesWhenHardLinksAreUnsupported() throws Exception {
    File dataDir = folder.newFolder("data");
    File snapshot = folder.newFolder("snapshot");
    File log = new File(snapshot, SnapshotLogger.SNAPSHOT_LOG_NAME);
    String suffix = "root.sg/0/0/source.tsfile";
    Path seq = snapshot.toPath().resolve("sequence").resolve(suffix);
    Path unseq = snapshot.toPath().resolve("unsequence").resolve(suffix);
    Files.createDirectories(seq.getParent());
    Files.createDirectories(unseq.getParent());
    Files.write(seq, new byte[] {1, 2, 3});
    Files.write(unseq, new byte[] {4, 5});
    try (SnapshotLogger logger = new SnapshotLogger(log)) {
      logger.logSnapshotId("snapshot");
      logger.logFile(seq.toFile());
      logger.logFile(unseq.toFile());
      logger.logEnd();
    }

    SnapshotLoader loader = new SnapshotLoader(snapshot.getAbsolutePath(), "root.sg", "0");
    SnapshotLogAnalyzer analyzer = new SnapshotLogAnalyzer(log);
    try {
      assertTrue(analyzer.isSnapshotComplete());
      int restored =
          Whitebox.invokeMethod(
              loader,
              "takeHardLinksFromSnapshotToDataDir",
              dataDir.getAbsolutePath(),
              snapshot,
              analyzer.getFileInfoSet());
      assertEquals(analyzer.getTotalFileCountInSnapshot(), restored);
    } finally {
      analyzer.close();
    }

    Files.delete(seq);
    Files.delete(unseq);
    assertArrayEquals(
        new byte[] {1, 2, 3},
        Files.readAllBytes(dataDir.toPath().resolve("sequence").resolve(suffix)));
    assertArrayEquals(
        new byte[] {4, 5},
        Files.readAllBytes(dataDir.toPath().resolve("unsequence").resolve(suffix)));
  }
}
