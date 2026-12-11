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

package org.apache.iotdb.db.pipe.receiver.protocol.thrift;

import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceWithModReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.db.storageengine.load.converter.PipeTsFileConversionTaskManager;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(LoadUtil.class)
public class IoTDBDataNodeReceiverDiskSpaceTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testSealKeepsStagedFileWhenAsyncLoadHasInsufficientDiskSpace() throws Exception {
    final File receiverDir = temporaryFolder.newFolder("receiver");
    final TestReceiver receiver = new TestReceiver(receiverDir);
    final String fileName = "disk-space.tsfile";
    final byte[] fileContent = new byte[] {1, 2, 3};
    final String taskId = UUID.randomUUID().toString();
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final boolean originalRequireUserIdentity = config.isPipeReceiverRequireUserIdentity();
    final DiskSpaceInsufficientException exception =
        new DiskSpaceInsufficientException(Collections.singletonList("load-dir"));

    config.setPipeReceiverRequireUserIdentity(false);
    try {
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          receiver.writeFilePiece(fileName, fileContent).getStatus().getCode());
      final File stagedFile = new File(receiverDir, fileName);
      final PipeTransferTsFileSealWithModReq request =
          PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                  fileName, fileContent.length, "root.db")
              .setConversionTaskInfo(taskId, false);

      PowerMockito.mockStatic(LoadUtil.class);
      PowerMockito.when(LoadUtil.loadFilesToActiveDir(anyMap(), anyList(), eq(true)))
          .thenThrow(exception);

      final TPipeTransferResp response = receiver.seal(request);

      Assert.assertEquals(
          TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(), response.getStatus().getCode());
      Assert.assertTrue(StatusUtils.needRetry(response.getStatus()));
      Assert.assertEquals(
          PipeTsFileConversionTaskManager.State.PAUSED,
          PipeTsFileConversionTaskManager.get(taskId).getState());
      Assert.assertTrue(stagedFile.isFile());
    } finally {
      config.setPipeReceiverRequireUserIdentity(originalRequireUserIdentity);
      PipeTsFileConversionTaskManager.markSuccess(taskId);
      receiver.handleExit();
    }
  }

  private static final class TestReceiver extends IoTDBDataNodeReceiver {

    private TestReceiver(final File receiverDir) {
      receiverFileDirWithIdSuffix.set(receiverDir);
      isUsingAsyncLoadTsFileStrategy.set(true);
    }

    private TPipeTransferResp writeFilePiece(final String fileName, final byte[] fileContent)
        throws IOException {
      return handleTransferFilePiece(
          PipeTransferTsFilePieceWithModReq.toTPipeTransferReq(fileName, 0, fileContent),
          false,
          true);
    }

    private TPipeTransferResp seal(final PipeTransferTsFileSealWithModReq request) {
      return handleTransferFileSealV2(request);
    }
  }
}
