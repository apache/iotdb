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

package org.apache.iotdb.commons.pipe.receiver;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.log.LoggerPeriodicalLogReducer;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.receiver.runtime.PipeReceiverRuntimeRegistry;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.IoTDBSinkRequestVersion;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFilePieceReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFileSealReqV1;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFileSealReqV2;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferHandshakeV1Req;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferHandshakeV2Req;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.response.PipeTransferFilePieceResp;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_EXCEPTION_DATA_CONVERT_ON_TYPE_MISMATCH_DEFAULT_VALUE;

/**
 * {@link IoTDBFileReceiver} is the parent class of receiver on both configNode and DataNode,
 * handling all the logic of parallel file receiving.
 */
public abstract class IoTDBFileReceiver implements IoTDBReceiver {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBFileReceiver.class);
  private static final String LEGACY_MOD_FILE_SUFFIX = ".mods";
  private static final String MOD_FILE_SUFFIX = ".mods2";
  protected final AtomicReference<File> receiverFileDirWithIdSuffix = new AtomicReference<>();

  // Used to generate transfer id, which is used to identify a receiver thread.
  private static final AtomicLong RECEIVER_ID_GENERATOR = new AtomicLong(0);
  protected final AtomicLong receiverId = new AtomicLong(0);

  // Used to restore the original thread name when the receiver is closed.
  private String originalThreadName;

  // The identity of the sender is only set after a successful handshake or taken from a logged in
  // session. There is deliberately no default user, because a missing identity must never degrade
  // to a privileged one.
  protected String username;
  protected String password;
  protected IAuditEntity userEntity;
  protected boolean hasPipeHandshakeCredential = false;

  protected long lastSuccessfulLoginTime = Long.MIN_VALUE;

  private static final PipeConfig PIPE_CONFIG = PipeConfig.getInstance();

  private File writingFile;
  private RandomAccessFile writingFileWriter;

  protected boolean shouldConvertDataTypeOnTypeMismatch =
      CONNECTOR_EXCEPTION_DATA_CONVERT_ON_TYPE_MISMATCH_DEFAULT_VALUE;

  // Used to determine current strategy is sync or async
  protected final AtomicBoolean isUsingAsyncLoadTsFileStrategy = new AtomicBoolean(false);
  protected final AtomicBoolean supportsCrcRetry = new AtomicBoolean(false);
  protected final AtomicBoolean validateTsFile = new AtomicBoolean(true);

  protected final AtomicBoolean shouldMarkAsPipeRequest = new AtomicBoolean(true);
  protected final AtomicBoolean skipIfNoPrivileges = new AtomicBoolean(false);

  protected String senderClusterId = PipeReceiverRuntimeRegistry.UNKNOWN;
  protected String receiverPipeName;
  protected long receiverPipeCreationTime = Long.MIN_VALUE;
  private final AtomicReference<String> pipeReceiverRuntimeSessionKey = new AtomicReference<>();
  private final AtomicReference<String> pipeReceiverRuntimeConnectionIdentity =
      new AtomicReference<>();

  @Override
  public IoTDBSinkRequestVersion getVersion() {
    return IoTDBSinkRequestVersion.VERSION_1;
  }

  protected TPipeTransferResp handleTransferHandshakeV1(final PipeTransferHandshakeV1Req req) {
    supportsCrcRetry.set(false);
    hasPipeHandshakeCredential = false;
    senderClusterId = PipeReceiverRuntimeRegistry.UNKNOWN;
    receiverPipeName = null;
    receiverPipeCreationTime = Long.MIN_VALUE;

    if (!CommonDescriptor.getInstance()
        .getConfig()
        .getTimestampPrecision()
        .equals(req.getTimestampPrecision())) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_HANDSHAKE_ERROR,
              String.format(
                  PipeMessages.RECEIVER_TIMESTAMP_PRECISION_MISMATCH,
                  CommonDescriptor.getInstance().getConfig().getTimestampPrecision(),
                  req.getTimestampPrecision()));
      PipeLogger.log(LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED, status);
      return new TPipeTransferResp(status);
    }

    if (originalThreadName == null) {
      originalThreadName = Thread.currentThread().getName();
    }
    receiverId.set(RECEIVER_ID_GENERATOR.incrementAndGet());
    Thread.currentThread()
        .setName(
            String.format(
                "Pipe-Receiver-%s-%s:%s", receiverId.get(), getSenderHost(), getSenderPort()));

    // Handshake restarts the transfer session. Reset the current writing state before recycling the
    // old receiver dir, otherwise the old file handle can survive across handshakes.
    resetCurrentWritingFileState();

    // Clear the original receiver file dir if exists
    if (receiverFileDirWithIdSuffix.get() != null) {
      if (receiverFileDirWithIdSuffix.get().exists()) {
        try {
          RetryUtils.retryOnException(
              () -> {
                FileUtils.deleteDirectory(receiverFileDirWithIdSuffix.get());
                return null;
              });
          LOGGER.info(
              PipeMessages.RECEIVER_ORIGINAL_DIR_DELETED,
              receiverId.get(),
              receiverFileDirWithIdSuffix.get().getPath());
        } catch (Exception e) {
          PipeLogger.log(
              LOGGER::warn,
              e,
              PipeMessages.RECEIVER_FAILED_DELETE_ORIGINAL_DIR,
              receiverId.get(),
              receiverFileDirWithIdSuffix.get().getPath(),
              e.getMessage());
        }
      } else {
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(
              PipeMessages.RECEIVER_ORIGINAL_DIR_NOT_EXIST,
              receiverId.get(),
              receiverFileDirWithIdSuffix.get().getPath());
        }
      }
      receiverFileDirWithIdSuffix.set(null);
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(PipeMessages.RECEIVER_DIR_NULL_NO_DELETE, receiverId.get());
      }
    }

    String receiverFileBaseDir;
    File newReceiverDir = null;
    for (int retryTimes = 0; retryTimes <= 1; retryTimes++) {
      try {
        receiverFileBaseDir = getReceiverFileBaseDir();
        if (Objects.isNull(receiverFileBaseDir)) {
          if (LoggerPeriodicalLogReducer.shouldLog(PipeMessages.RECEIVER_FAILED_INIT_FOLDER_FULL)) {
            PipeLogger.log(
                LOGGER::warn, PipeMessages.RECEIVER_FAILED_INIT_FOLDER_FULL, receiverId.get());
          }
          return new TPipeTransferResp(StatusUtils.getStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT));
        }
      } catch (Exception e) {
        if (LoggerPeriodicalLogReducer.shouldLog(
            PipeMessages.RECEIVER_FAILED_CREATE_FOLDER_FULL
                + e.getClass().getName()
                + e.getMessage())) {
          PipeLogger.log(
              LOGGER::warn, e, PipeMessages.RECEIVER_FAILED_CREATE_FOLDER_FULL, receiverId.get());
        }
        return new TPipeTransferResp(StatusUtils.getStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT));
      }

      try {
        // Create a new receiver file dir
        newReceiverDir = new File(receiverFileBaseDir, Long.toString(receiverId.get()));
        if (newReceiverDir.exists() || newReceiverDir.mkdirs()) {
          receiverFileDirWithIdSuffix.set(newReceiverDir);
          LOGGER.info(
              PipeMessages.RECEIVER_HANDSHAKE_SUCCESS,
              receiverId.get(),
              getSenderHost(),
              getSenderPort(),
              newReceiverDir.getPath());
          return new TPipeTransferResp(RpcUtils.SUCCESS_STATUS);
        }
      } catch (Exception ignored) {
      }
      PipeLogger.log(
          LOGGER::warn,
          PipeMessages.RECEIVER_FAILED_CREATE_DIR,
          receiverId.get(),
          Objects.nonNull(newReceiverDir) ? newReceiverDir.getPath() : null);
      markFileBaseDirStateAbnormal(receiverFileBaseDir);
    }
    return new TPipeTransferResp(
        RpcUtils.getStatus(
            TSStatusCode.PIPE_HANDSHAKE_ERROR,
            String.format(
                PipeMessages.RECEIVER_FAILED_CREATE_DIR_STATUS, newReceiverDir.getPath())));
  }

  protected abstract String getReceiverFileBaseDir() throws Exception;

  protected abstract void markFileBaseDirStateAbnormal(String dir);

  protected abstract String getSenderHost();

  protected abstract String getSenderPort();

  protected TPipeTransferResp handleTransferHandshakeV2(final PipeTransferHandshakeV2Req req)
      throws IOException {
    supportsCrcRetry.set(false);
    hasPipeHandshakeCredential = false;

    // Reject to handshake if the receiver can not take clusterId from config node.
    final String clusterIdFromConfigNode = getClusterId();
    if (clusterIdFromConfigNode == null) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_HANDSHAKE_ERROR, PipeMessages.RECEIVER_CANNOT_GET_CLUSTER_ID);
      PipeLogger.log(
          LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED_WITH_ID, receiverId.get(), status);
      return new TPipeTransferResp(status);
    }

    // Reject to handshake if the request does not contain sender's clusterId.
    final String clusterIdFromHandshakeRequest =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID);
    if (clusterIdFromHandshakeRequest == null) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_HANDSHAKE_ERROR, PipeMessages.RECEIVER_NO_CLUSTER_ID_IN_REQUEST);
      PipeLogger.log(
          LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED_WITH_ID, receiverId.get(), status);
      return new TPipeTransferResp(status);
    }

    // Reject to handshake if the receiver and sender are from the same cluster.
    if (Objects.equals(clusterIdFromConfigNode, clusterIdFromHandshakeRequest)) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_HANDSHAKE_ERROR,
              String.format(PipeMessages.RECEIVER_SAME_CLUSTER, clusterIdFromHandshakeRequest));
      PipeLogger.log(
          LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED_WITH_ID, receiverId.get(), status);
      return new TPipeTransferResp(status);
    }

    // Reject to handshake if the request does not contain timestampPrecision.
    final String timestampPrecision =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION);
    if (timestampPrecision == null) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_HANDSHAKE_ERROR, PipeMessages.RECEIVER_NO_TIMESTAMP_PRECISION);
      PipeLogger.log(
          LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED_WITH_ID, receiverId.get(), status);
      return new TPipeTransferResp(status);
    }

    // The user id carried by the handshake is supplied by the sender and can be forged, so it is
    // deliberately ignored here. The audit entity is resolved by the receiver after the credentials
    // have been verified, see createAuditEntity.
    String cliHostname = "";

    final String cliHostnameString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLI_HOSTNAME);
    if (cliHostnameString != null) {
      cliHostname = cliHostnameString;
    }

    final String usernameString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME);
    final String passwordString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD);
    if (usernameString == null || passwordString == null) {
      return new TPipeTransferResp(
          RpcUtils.getStatus(
              TSStatusCode.NOT_LOGIN,
              PipeMessages.MESSAGE_PIPE_HANDSHAKE_MISSING_USERNAME_OR_PASSWORD_BDC2F19E));
    }

    // A connection may only ever stand for one user. If it is already authenticated as somebody
    // else, the credentials of this handshake must not rebind it: the statements of the transfer
    // would otherwise be executed with the privileges of the other user.
    final String loggedInSessionUsername = getLoggedInSessionUsername();
    if (Objects.nonNull(loggedInSessionUsername)
        && !loggedInSessionUsername.equals(usernameString)) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.NO_PERMISSION,
              String.format(
                  PipeMessages
                      .MESSAGE_THE_PIPE_RECEIVER_CONNECTION_IS_ALREADY_AUTHENTICATED_AS_ANOTHER_USER_AND_CANNOT_BE_USED_TO_TRANSFER_DATA_AS_ARG_FFA5DF78,
                  usernameString));
      PipeLogger.log(
          LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED_WITH_ID, receiverId.get(), status);
      return new TPipeTransferResp(status);
    }

    username = usernameString;
    password = passwordString;
    userEntity = null;
    hasPipeHandshakeCredential = true;

    final TSStatus status;
    try {
      status = login();
    } catch (final Exception e) {
      hasPipeHandshakeCredential = false;
      userEntity = null;
      throw e;
    }
    if (status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      hasPipeHandshakeCredential = false;
      userEntity = null;
      PipeLogger.log(
          LOGGER::warn, PipeMessages.RECEIVER_HANDSHAKE_FAILED_LOGIN, receiverId.get(), status);
      return new TPipeTransferResp(status);
    } else {
      lastSuccessfulLoginTime = System.currentTimeMillis();
      userEntity = createAuditEntity(username, cliHostname);
      LOGGER.info(PipeMessages.RECEIVER_USER_LOGIN_SUCCESS, receiverId.get(), username);
    }

    final String shouldConvertDataTypeOnTypeMismatchString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CONVERT_ON_TYPE_MISMATCH);
    if (shouldConvertDataTypeOnTypeMismatchString != null) {
      shouldConvertDataTypeOnTypeMismatch =
          Boolean.parseBoolean(shouldConvertDataTypeOnTypeMismatchString);
    }

    final String loadTsFileStrategyString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_LOAD_TSFILE_STRATEGY);
    if (loadTsFileStrategyString != null) {
      isUsingAsyncLoadTsFileStrategy.set(
          Objects.equals(
              PipeSinkConstant.CONNECTOR_LOAD_TSFILE_STRATEGY_ASYNC_VALUE,
              loadTsFileStrategyString));
    }
    validateTsFile.set(
        Boolean.parseBoolean(
            req.getParams()
                .getOrDefault(
                    PipeTransferHandshakeConstant.HANDSHAKE_KEY_VALIDATE_TSFILE, "true")));

    shouldMarkAsPipeRequest.set(
        Boolean.parseBoolean(
            req.getParams()
                .getOrDefault(
                    PipeTransferHandshakeConstant.HANDSHAKE_KEY_MARK_AS_PIPE_REQUEST, "true")));

    skipIfNoPrivileges.set(
        Boolean.parseBoolean(
            req.getParams()
                .getOrDefault(PipeTransferHandshakeConstant.HANDSHAKE_KEY_SKIP_IF, "false")));

    final String pipeNameString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_NAME);
    final String pipeCreationTimeString =
        req.getParams().get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_CREATION_TIME);

    // Handle the handshake request as a v1 request.
    // Here we construct a fake "dataNode" request to valid from v1 validation logic, though
    // it may not require the actual type of the v1 request.
    final TPipeTransferResp handshakeResp =
        handleTransferHandshakeV1(
            new PipeTransferHandshakeV1Req() {
              @Override
              protected PipeRequestType getPlanType() {
                return PipeRequestType.HANDSHAKE_DATANODE_V1;
              }
            }.convertToTPipeTransferReq(timestampPrecision));
    if (isSuccess(handshakeResp)) {
      senderClusterId = clusterIdFromHandshakeRequest;
      receiverPipeName = pipeNameString;
      receiverPipeCreationTime = parsePipeCreationTime(pipeCreationTimeString);
      supportsCrcRetry.set(
          Boolean.parseBoolean(
              req.getParams()
                  .getOrDefault(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CRC_RETRY, "false")));
    }
    hasPipeHandshakeCredential =
        handshakeResp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode();
    if (!hasPipeHandshakeCredential) {
      // The handshake did not complete, so the identity of this transfer can not be used.
      userEntity = null;
    }
    return handshakeResp;
  }

  protected abstract String getClusterId();

  protected boolean shouldLogin() {
    final long pipeReceiverLoginPeriodicVerificationIntervalMs =
        PIPE_CONFIG.getPipeReceiverLoginPeriodicVerificationIntervalMs();
    return pipeReceiverLoginPeriodicVerificationIntervalMs >= 0
        && lastSuccessfulLoginTime
            < System.currentTimeMillis() - pipeReceiverLoginPeriodicVerificationIntervalMs;
  }

  protected TSStatus loginIfNecessary() {
    if (shouldLogin()) {
      final TSStatus permissionCheckStatus = login();
      if (permissionCheckStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        PipeLogger.log(
            LOGGER::warn,
            PipeMessages.RECEIVER_FAILED_LOGIN,
            receiverId.get(),
            username,
            permissionCheckStatus);
        return permissionCheckStatus;
      } else {
        lastSuccessfulLoginTime = System.currentTimeMillis();
      }
    }
    return StatusUtils.OK;
  }

  protected TSStatus getNotLoggedInStatus() {
    return RpcUtils.getStatus(
        TSStatusCode.NOT_LOGIN,
        PipeMessages
            .MESSAGE_LOG_IN_FAILED_EITHER_YOU_ARE_NOT_AUTHORIZED_OR_THE_SESSION_HAS_TIMED_OUT_A2078D30);
  }

  protected TSStatus getUnsupportedHandshakeV1Status() {
    return RpcUtils.getStatus(
        TSStatusCode.PIPE_HANDSHAKE_ERROR,
        PipeMessages
            .MESSAGE_PIPE_HANDSHAKE_V1_IS_NO_LONGER_SUPPORTED_PLEASE_USE_HANDSHAKE_V2_WITH_USERNAME_AND_PASSWORD_85FE0371);
  }

  protected abstract TSStatus login();

  /**
   * Returns the user name of the client session that this connection is authenticated with, or
   * {@code null} if the connection carries no logged in session.
   *
   * <p>A handshake is rejected when it tries to authenticate a connection with another user, so
   * that the identity of a transfer is always the one whose credentials were verified.
   */
  protected String getLoggedInSessionUsername() {
    return null;
  }

  /**
   * Creates the audit entity of a sender whose credentials have been verified.
   *
   * <p>The identity is resolved on the receiver side. Names and ids carried by the handshake are
   * not authoritative, so implementations must look the user up in the user manager of their own
   * node instead of trusting the sender.
   */
  protected IAuditEntity createAuditEntity(final String username, final String cliHostname) {
    return new UserEntity(-1L, username, cliHostname);
  }

  protected final TPipeTransferResp handleTransferFilePiece(
      final PipeTransferFilePieceReq req,
      final boolean isRequestThroughAirGap,
      final boolean isSingleFile) {
    try (final AutoCloseable ignored = tryAllocateMemoryForFilePiece(req)) {
      updateWritingFileIfNeeded(req.getFileName(), isSingleFile);

      if (req.isSetCrc32() && req.getStartWritingOffset() == 0 && writingFileWriter.length() > 0) {
        truncateWritingFile(0);
      }

      // If the request is through air gap, the sender will resend the file piece from the beginning
      // of the file. So the receiver should reset the offset of the writing file to the beginning
      // of the file.
      if (isRequestThroughAirGap && req.getStartWritingOffset() < writingFileWriter.length()) {
        truncateWritingFile(req.getStartWritingOffset());
      }

      if (!isWritingFileOffsetCorrect(req.getStartWritingOffset())) {
        if (!writingFile.getName().endsWith(TsFileConstant.TSFILE_SUFFIX)) {
          // If the file is a tsFile, then the content will not be changed for a specific filename.
          // However, for other files (mod, snapshot, etc.) the content varies for the same name in
          // different times, then we must rewrite the file to apply the newest version.
          truncateWritingFile(0);
        }

        final TSStatus status =
            RpcUtils.getStatus(
                TSStatusCode.PIPE_TRANSFER_FILE_OFFSET_RESET,
                String.format(
                    PipeMessages.REQUEST_SENDER_RESET_OFFSET,
                    req.getStartWritingOffset(),
                    writingFileWriter.length()));
        PipeLogger.log(
            LOGGER::warn, PipeMessages.RECEIVER_FILE_OFFSET_RESET, receiverId.get(), status);
        return PipeTransferFilePieceResp.toTPipeTransferResp(status, writingFileWriter.length());
      }

      writingFileWriter.write(req.getFilePiece());
      return PipeTransferFilePieceResp.toTPipeTransferResp(
          RpcUtils.SUCCESS_STATUS, writingFileWriter.length());
    } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
      final TSStatus status =
          getReceiverTemporaryUnavailableStatus(
              PipeMessages.LOG_RECEIVING_PIPE_FILE_PIECE_6162A697, getFilePieceSizeInBytes(req), e);
      PipeLogger.log(
          LOGGER::warn, e, PipeMessages.RECEIVER_FAILED_WRITE_FILE_PIECE, receiverId.get(), req);
      try {
        return PipeTransferFilePieceResp.toTPipeTransferResp(
            status, PipeTransferFilePieceResp.ERROR_END_OFFSET);
      } catch (Exception ex) {
        return PipeTransferFilePieceResp.toTPipeTransferResp(status);
      }
    } catch (final Exception e) {
      PipeLogger.log(
          LOGGER::warn, e, PipeMessages.RECEIVER_FAILED_WRITE_FILE_PIECE, receiverId.get(), req);
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(PipeMessages.FAILED_TO_WRITE_FILE_PIECE, e.getMessage()));
      try {
        return PipeTransferFilePieceResp.toTPipeTransferResp(
            status, PipeTransferFilePieceResp.ERROR_END_OFFSET);
      } catch (Exception ex) {
        return PipeTransferFilePieceResp.toTPipeTransferResp(status);
      }
    }
  }

  private void truncateWritingFile(final long size) throws IOException {
    try {
      writingFileWriter.close();
      writingFileWriter = null;

      Exception truncationFailure = null;
      try {
        org.apache.iotdb.commons.utils.FileUtils.truncateFile(writingFile, size);
      } catch (final IOException | RuntimeException e) {
        truncationFailure = e;
      }

      try {
        writingFileWriter = new RandomAccessFile(writingFile, "rw");
        writingFileWriter.seek(size);
      } catch (final IOException | RuntimeException e) {
        if (Objects.nonNull(truncationFailure)) {
          e.addSuppressed(truncationFailure);
        }
        throw e;
      }

      if (truncationFailure instanceof IOException) {
        throw (IOException) truncationFailure;
      }
      if (truncationFailure instanceof RuntimeException) {
        throw (RuntimeException) truncationFailure;
      }
    } catch (final IOException | RuntimeException e) {
      resetCurrentWritingFileState();
      throw e;
    }
  }

  protected AutoCloseable tryAllocateMemoryForFilePiece(final PipeTransferFilePieceReq req)
      throws PipeRuntimeOutOfMemoryCriticalException {
    return () -> {};
  }

  protected TSStatus getReceiverTemporaryUnavailableStatus(
      final String action,
      final long requestedMemorySizeInBytes,
      final PipeRuntimeOutOfMemoryCriticalException e) {
    return new TSStatus(TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
        .setMessage(
            String.format(
                PipeMessages.RECEIVER_TEMPORARILY_OUT_OF_MEMORY_FORMAT,
                action,
                requestedMemorySizeInBytes,
                e.getMessage()));
  }

  private static long getFilePieceSizeInBytes(final PipeTransferFilePieceReq req) {
    return req.getFilePiece() == null ? 0 : req.getFilePiece().length;
  }

  protected final void updateWritingFileIfNeeded(final String fileName, final boolean isSingleFile)
      throws IOException {
    if (isFileExistedAndNameCorrect(fileName)) {
      return;
    }

    LOGGER.debug(
        PipeMessages.RECEIVER_WRITING_FILE_NOT_EXIST,
        receiverId.get(),
        fileName,
        writingFile == null ? "null" : writingFile.getPath());

    closeCurrentWritingFileWriter(!isSingleFile);
    // If there are multiple files we can not delete the current file
    // instead they will be deleted after seal request
    if (writingFile != null && isSingleFile) {
      deleteCurrentWritingFile();
    }

    // Make sure receiver file dir exists
    // This may be useless, because receiver file dir is created when handshake. just in case.
    if (!receiverFileDirWithIdSuffix.get().exists()) {
      if (receiverFileDirWithIdSuffix.get().mkdirs()) {
        LOGGER.debug(
            PipeMessages.RECEIVER_FILE_DIR_CREATED,
            receiverId.get(),
            receiverFileDirWithIdSuffix.get().getPath());
      } else {
        LOGGER.error(
            PipeMessages.RECEIVER_FAILED_CREATE_FILE_DIR,
            receiverId.get(),
            receiverFileDirWithIdSuffix.get().getPath());
      }
    }
    final Path targetPath = resolveReceiverFilePath(fileName);

    writingFile = targetPath.toFile();
    writingFileWriter = new RandomAccessFile(writingFile, "rw");
    LOGGER.debug(
        PipeMessages.RECEIVER_WRITING_FILE_CREATED, receiverId.get(), writingFile.getPath());
  }

  private boolean isFileExistedAndNameCorrect(final String fileName) {
    try {
      return writingFile != null
          && writingFile.exists()
          && writingFileWriter != null
          && receiverFileDirWithIdSuffix.get() != null
          && writingFile
              .toPath()
              .toAbsolutePath()
              .normalize()
              .equals(resolveReceiverFilePath(fileName));
    } catch (final IOException e) {
      PipeLogger.log(
          LOGGER::warn, e, PipeMessages.RECEIVER_ILLEGAL_FILENAME, receiverId.get(), fileName);
      return false;
    }
  }

  private Path resolveReceiverFilePath(final String fileName) throws IOException {
    try {
      return PipeReceiverFilePathUtils.resolveFilePath(
          receiverFileDirWithIdSuffix.get().toPath(), fileName);
    } catch (final IOException e) {
      LOGGER.error(PipeMessages.RECEIVER_PATH_TRAVERSAL, receiverId.get(), fileName);
      throw e;
    }
  }

  private void closeCurrentWritingFileWriter(final boolean fsyncBeforeClose) {
    if (writingFileWriter != null) {
      try {
        if (PIPE_CONFIG.getPipeFileReceiverFsyncEnabled() && fsyncBeforeClose) {
          writingFileWriter.getFD().sync();
        }
        writingFileWriter.close();
        LOGGER.info(
            PipeMessages.RECEIVER_WRITER_CLOSED,
            receiverId.get(),
            writingFile == null ? "null" : writingFile.getPath(),
            writingFile == null ? 0 : writingFile.length());
      } catch (final Exception e) {
        PipeLogger.log(
            LOGGER::warn,
            e,
            PipeMessages.RECEIVER_FAILED_CLOSE_WRITER,
            receiverId.get(),
            writingFile == null ? "null" : writingFile.getPath(),
            e.getMessage());
      }
      writingFileWriter = null;
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(PipeMessages.RECEIVER_WRITER_NULL, receiverId.get());
      }
    }
  }

  private void deleteCurrentWritingFile() {
    if (writingFile != null) {
      deleteFile(writingFile);
      writingFile = null;
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(PipeMessages.RECEIVER_FILE_NULL, receiverId.get());
      }
    }
  }

  private void resetCurrentWritingFileState() {
    closeCurrentWritingFileWriter(false);
    writingFile = null;
  }

  private void deleteFile(final File file) {
    if (file.exists()) {
      try {
        RetryUtils.retryOnException(() -> FileUtils.delete(file));
        LOGGER.info(PipeMessages.RECEIVER_ORIGINAL_FILE_DELETED, receiverId.get(), file.getPath());
      } catch (final Exception e) {
        PipeLogger.log(
            LOGGER::warn,
            e,
            PipeMessages.RECEIVER_FAILED_DELETE_FILE,
            receiverId.get(),
            file.getPath(),
            e.getMessage());
      }
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            PipeMessages.RECEIVER_ORIGINAL_FILE_NOT_EXIST, receiverId.get(), file.getPath());
      }
    }
  }

  private boolean isWritingFileOffsetCorrect(final long offset) throws IOException {
    final boolean offsetCorrect = writingFileWriter.length() == offset;
    if (!offsetCorrect) {
      PipeLogger.log(
          LOGGER::warn,
          PipeMessages.RECEIVER_FILE_OFFSET_MISMATCH,
          receiverId.get(),
          writingFile.getPath(),
          writingFileWriter.length(),
          offset);
    }
    return offsetCorrect;
  }

  protected final TPipeTransferResp handleTransferFileSealV1(final PipeTransferFileSealReqV1 req) {
    File sealedWritingFile = null;
    boolean shouldDeleteSealedFile = true;
    boolean shouldPreserveSealedFile = false;
    try {
      if (!isWritingFileAvailable()) {
        final TSStatus status =
            RpcUtils.getStatus(
                TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
                String.format(PipeMessages.FAILED_TO_SEAL_FILE_NOT_AVAILABLE, writingFile));
        PipeLogger.log(LOGGER::warn, status.getMessage());
        return new TPipeTransferResp(status);
      }

      final TPipeTransferResp resp = checkFinalFileSeal(req.getFileName(), req.getFileLength());
      if (Objects.nonNull(resp)) {
        return resp;
      }

      sealedWritingFile = writingFile;
      final String fileAbsolutePath = sealedWritingFile.getAbsolutePath();

      // Sync here is necessary to ensure that the data is written to the disk. Or data region may
      // load the file before the data is written to the disk and cause unexpected behavior after
      // system restart. (e.g., empty file in data region's data directory)
      if (PIPE_CONFIG.getPipeFileReceiverFsyncEnabled()) {
        writingFileWriter.getFD().sync();
      }
      // 1. The writing file writer must be closed, otherwise it may cause concurrent errors during
      // the process of loading tsfile when parsing tsfile.
      //
      // 2. The writing file must be set to null, otherwise if the next passed tsfile has the same
      // name as the current tsfile, it will bypass the judgment logic of
      // updateWritingFileIfNeeded#isFileExistedAndNameCorrect, and continue to write to the already
      // loaded file. Since the writing file writer has already been closed, it will throw a Stream
      // Close exception.
      writingFileWriter.close();
      writingFileWriter = null;

      // Clear the reference before loading so the next file transfer can not reuse the same path.
      // The loader owns cleanup after a successful load.
      writingFile = null;

      final TSStatus status = loadFileV1(req, fileAbsolutePath);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && PipeTransferIntegrityUtils.isStructureCorruption(status)) {
        status.setCode(TSStatusCode.PIPE_TRANSFER_FILE_STRUCTURE_CORRUPTION.getStatusCode());
        // A sender that advertised CRC retry will resend the file without CRC after a structural
        // failure. Defer archiving until that retry also fails.
        if (!supportsCrcRetry.get() || req.isSetCrc32()) {
          shouldPreserveSealedFile =
              !onFileStructureLoadFailure(Collections.singletonList(fileAbsolutePath), status);
        }
      }
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        shouldDeleteSealedFile = false;
        LOGGER.debug(PipeMessages.RECEIVER_SEAL_FILE_SUCCESS, receiverId.get(), fileAbsolutePath);
      } else {
        PipeLogger.log(
            LOGGER::warn,
            PipeMessages.RECEIVER_FAILED_SEAL_FILE,
            receiverId.get(),
            fileAbsolutePath,
            status.getMessage());
      }
      return new TPipeTransferResp(status);
    } catch (final Exception e) {
      PipeLogger.log(
          LOGGER::warn,
          e,
          PipeMessages.RECEIVER_FAILED_SEAL_FILE_FROM_REQ,
          receiverId.get(),
          writingFile,
          req);
      return new TPipeTransferResp(
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(PipeMessages.FAILED_TO_SEAL_FILE, writingFile, e.getMessage())));
    } finally {
      // If the writing file is not sealed successfully, the writing file will be deleted.
      // All pieces of the writing file and its mod (if exists) should be retransmitted by the
      // sender.
      closeCurrentWritingFileWriter(false);
      if (shouldDeleteSealedFile && !shouldPreserveSealedFile) {
        if (writingFile != null) {
          deleteCurrentWritingFile();
        } else if (sealedWritingFile != null) {
          deleteFile(sealedWritingFile);
        }
      }
    }
  }

  // Support null in fileName list, which means that this file is optional and is currently absent
  protected final TPipeTransferResp handleTransferFileSealV2(final PipeTransferFileSealReqV2 req) {
    final List<String> fileNames = req.getFileNames();
    final String tsFileName = fileNames.isEmpty() ? null : fileNames.get(fileNames.size() - 1);
    final boolean isTsFileSealWithMod =
        req.getType() == PipeRequestType.TRANSFER_TS_FILE_SEAL_WITH_MOD.getType();
    TSStatus loadStatus = null;
    boolean shouldPreserveSealedFiles = false;
    try {
      final List<File> files =
          fileNames.stream()
              .map(
                  fileName -> {
                    if (Objects.isNull(fileName)) {
                      return null;
                    }
                    try {
                      return resolveReceiverFilePath(fileName).toFile();
                    } catch (final IOException e) {
                      throw new IllegalArgumentException(e);
                    }
                  })
              .collect(Collectors.toList());

      if (!isWritingFileAvailable()) {
        final TSStatus status =
            RpcUtils.getStatus(
                TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
                String.format(
                    PipeMessages.FAILED_TO_SEAL_FILE_MULTI, req.getFileNames(), writingFile));
        PipeLogger.log(LOGGER::warn, status.getMessage());
        return new TPipeTransferResp(status);
      }

      // Any of the transferred files cannot be empty, or else the receiver
      // will not sense this file because no pieces are sent
      for (int i = 0; i < fileNames.size(); ++i) {
        final String fileName = fileNames.get(i);
        if (Objects.nonNull(fileName)) {
          final TPipeTransferResp resp;
          if (i == fileNames.size() - 1) {
            resp = checkFinalFileSeal(fileName, req.getFileLengths().get(i));
          } else {
            if (isTsFileSealWithMod && !isExpectedModSidecarFileName(fileName, tsFileName)) {
              final TSStatus status =
                  RpcUtils.getStatus(
                      TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
                      String.format(
                          PipeMessages
                              .INVALID_MODIFICATION_FILE_NAME_ARG_FOR_TSFILE_ARG_EXPECTED_ARG_OR_ARG_B5CCC358,
                          fileName,
                          tsFileName,
                          tsFileName + LEGACY_MOD_FILE_SUFFIX,
                          tsFileName + MOD_FILE_SUFFIX));
              PipeLogger.log(LOGGER::warn, status.getMessage());
              return new TPipeTransferResp(status);
            }
            resp = checkNonFinalFileSeal(files.get(i), fileName, req.getFileLengths().get(i));
          }
          if (Objects.nonNull(resp)) {
            return resp;
          }
        }
      }

      // Sync here is necessary to ensure that the data is written to the disk. Or data region may
      // load the file before the data is written to the disk and cause unexpected behavior after
      // system restart. (e.g., empty file in data region's data directory)
      if (PIPE_CONFIG.getPipeFileReceiverFsyncEnabled()) {
        writingFileWriter.getFD().sync();
      }
      // 1. The writing file writer must be closed, otherwise it may cause concurrent errors during
      // the process of loading tsfile when parsing tsfile.
      //
      // 2. The writing file must be set to null, otherwise if the next passed tsfile has the same
      // name as the current tsfile, it will bypass the judgment logic of
      // updateWritingFileIfNeeded#isFileExistedAndNameCorrect, and continue to write to the already
      // loaded file. Since the writing file writer has already been closed, it will throw a Stream
      // Close exception.
      writingFileWriter.close();
      writingFileWriter = null;

      // WritingFile will be deleted after load if no exception occurs
      writingFile = null;

      final List<String> fileAbsolutePaths =
          files.stream()
              .map(file -> Objects.nonNull(file) ? file.getAbsolutePath() : null)
              .collect(Collectors.toList());

      final TSStatus status = loadFileV2(req, fileAbsolutePaths);
      loadStatus = status;
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && PipeTransferIntegrityUtils.isStructureCorruption(status)) {
        status.setCode(TSStatusCode.PIPE_TRANSFER_FILE_STRUCTURE_CORRUPTION.getStatusCode());
        // A sender that advertised CRC retry will resend an unchecked file group.
        if (!supportsCrcRetry.get() || req.isSetCrc32()) {
          shouldPreserveSealedFiles = !onFileStructureLoadFailure(fileAbsolutePaths, status);
        }
      }
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        LOGGER.debug(PipeMessages.RECEIVER_SEAL_FILE_SUCCESS, receiverId.get(), fileAbsolutePaths);
      } else {
        PipeLogger.log(
            LOGGER::warn,
            PipeMessages.RECEIVER_FAILED_SEAL_FILE_STATUS,
            receiverId.get(),
            fileAbsolutePaths,
            status);
      }
      return new TPipeTransferResp(status);
    } catch (final Exception e) {
      final Throwable rootCause = e instanceof IllegalArgumentException ? e.getCause() : e;
      PipeLogger.log(
          LOGGER::warn,
          rootCause,
          PipeMessages.RECEIVER_FAILED_SEAL_FILE_FROM_REQ,
          receiverId.get(),
          fileNames,
          req);
      return new TPipeTransferResp(
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(
                  PipeMessages.FAILED_TO_SEAL_FILE,
                  fileNames,
                  rootCause == null ? e.getMessage() : rootCause.getMessage())));
    } finally {
      // If the writing file is not sealed successfully, the writing file will be deleted.
      // All pieces of the writing file and its mod(if exists) should be retransmitted by the
      // sender.
      closeCurrentWritingFileWriter(false);
      // Clear the directory instead of only deleting the referenced files in seal request
      // to avoid previously undeleted file being redundant when transferring multi files
      if (!shouldPreserveSealedFiles && shouldDeleteSealedFilesOnFailure(req, loadStatus)) {
        IoTDBReceiverAgent.cleanPipeReceiverDir(receiverFileDirWithIdSuffix.get());
      }
    }
  }

  /**
   * Decides whether files in the receiver's staging directory should be removed after a V2 seal.
   * The default keeps the historical behavior. A receiver may retain files when a conversion task
   * is retryable so that a sender retry can resume the same task without losing its input.
   */
  protected boolean shouldDeleteSealedFilesOnFailure(
      final PipeTransferFileSealReqV2 req, final TSStatus loadStatus) {
    return true;
  }

  protected boolean onFileStructureLoadFailure(
      final List<String> fileAbsolutePaths, final TSStatus status) {
    return true;
  }

  private static boolean isExpectedModSidecarFileName(
      final String fileName, final String tsFileName) {
    return tsFileName != null
        && (fileName.equals(tsFileName + LEGACY_MOD_FILE_SUFFIX)
            || fileName.equals(tsFileName + MOD_FILE_SUFFIX));
  }

  private TPipeTransferResp checkNonFinalFileSeal(
      final File file, final String fileName, final long fileLength) throws IOException {
    if (!file.exists()) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(PipeMessages.FAILED_TO_SEAL_FILE_NOT_EXIST, fileName));
      PipeLogger.log(
          LOGGER::warn,
          PipeMessages.RECEIVER_FAILED_SEAL_FILE_NOT_EXIST,
          receiverId.get(),
          fileName);
      return new TPipeTransferResp(status);
    }

    if (fileLength != file.length()) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(
                  PipeMessages.FAILED_TO_SEAL_FILE_LENGTH_INCORRECT,
                  fileName,
                  fileLength,
                  file.length()));
      PipeLogger.log(
          LOGGER::warn,
          PipeMessages.RECEIVER_FAILED_SEAL_FILE_LENGTH_INCORRECT,
          receiverId.get(),
          fileName,
          fileLength,
          file.length());
      return new TPipeTransferResp(status);
    }

    return null;
  }

  private TPipeTransferResp checkFinalFileSeal(final String fileName, final long fileLength)
      throws IOException {
    if (!isFileExistedAndNameCorrect(fileName)) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(
                  PipeMessages.FAILED_TO_SEAL_FILE_WRITING_FILE_MISMATCH, fileName, writingFile));
      PipeLogger.log(
          LOGGER::warn,
          PipeMessages.RECEIVER_FAILED_SEAL_FILE_WRITING,
          receiverId.get(),
          fileName,
          writingFile);
      return new TPipeTransferResp(status);
    }

    if (!isWritingFileOffsetCorrect(fileLength)) {
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
              String.format(
                  PipeMessages.FAILED_TO_SEAL_FILE_LENGTH_INCORRECT,
                  fileName,
                  fileLength,
                  writingFileWriter.length()));
      PipeLogger.log(
          LOGGER::warn,
          PipeMessages.RECEIVER_FAILED_SEAL_FILE_LENGTH_INCORRECT,
          receiverId.get(),
          fileName,
          fileLength,
          writingFileWriter.length());
      return new TPipeTransferResp(status);
    }

    return null;
  }

  private boolean isWritingFileAvailable() {
    final boolean isWritingFileAvailable =
        writingFile != null && writingFile.exists() && writingFileWriter != null;
    if (!isWritingFileAvailable) {
      LOGGER.info(
          PipeMessages.RECEIVER_FILE_NOT_AVAILABLE,
          receiverId.get(),
          writingFile,
          writingFile == null,
          writingFile != null && writingFile.exists(),
          writingFileWriter == null);
    }
    return isWritingFileAvailable;
  }

  protected abstract TSStatus loadFileV1(
      final PipeTransferFileSealReqV1 req, final String fileAbsolutePath) throws IOException;

  protected abstract TSStatus loadFileV2(
      final PipeTransferFileSealReqV2 req, final List<String> fileAbsolutePaths)
      throws IOException, IllegalPathException;

  protected synchronized void recordPipeReceiverHandshake(
      final String receiverNodeType, final int receiverNodeId, final String protocol) {
    final String senderHost = getSenderHost();
    final String senderPort = getSenderPort();
    final String connectionIdentity =
        String.format(
            "%s-%s-%s-%s-%s", receiverNodeType, receiverNodeId, protocol, senderHost, senderPort);
    if (!Objects.equals(connectionIdentity, pipeReceiverRuntimeConnectionIdentity.get())
        || pipeReceiverRuntimeSessionKey.get() == null) {
      final String oldSessionKey =
          pipeReceiverRuntimeSessionKey.getAndSet(
              String.format(
                  "%s-%s-%s-%s", receiverNodeType, receiverNodeId, protocol, receiverId.get()));
      pipeReceiverRuntimeConnectionIdentity.set(connectionIdentity);
      PipeReceiverRuntimeRegistry.getInstance().deregister(oldSessionKey);
    }

    // A receiver object represents one physical connection, while receiverId changes on every
    // handshake. Keep its runtime session key stable so repeated handshakes can associate multiple
    // pipes with the same connection.
    final String sessionKey = pipeReceiverRuntimeSessionKey.get();
    PipeReceiverRuntimeRegistry.getInstance()
        .registerOrUpdateSession(
            sessionKey,
            receiverNodeType,
            receiverNodeId,
            protocol,
            senderHost,
            parseSenderPort(senderPort),
            username,
            senderClusterId,
            receiverPipeName,
            receiverPipeCreationTime,
            System.currentTimeMillis());
  }

  protected void recordPipeReceiverTransfer() {
    PipeReceiverRuntimeRegistry.getInstance()
        .markTransfer(pipeReceiverRuntimeSessionKey.get(), System.currentTimeMillis());
  }

  protected synchronized void clearPipeReceiverRuntime() {
    pipeReceiverRuntimeConnectionIdentity.set(null);
    PipeReceiverRuntimeRegistry.getInstance()
        .deregister(pipeReceiverRuntimeSessionKey.getAndSet(null));
  }

  protected static boolean isSuccess(final TPipeTransferResp resp) {
    return resp != null
        && resp.getStatus() != null
        && resp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode();
  }

  private static int parseSenderPort(final String senderPort) {
    try {
      return Integer.parseInt(senderPort);
    } catch (final Exception e) {
      return -1;
    }
  }

  private static long parsePipeCreationTime(final String pipeCreationTime) {
    if (pipeCreationTime == null) {
      return Long.MIN_VALUE;
    }
    try {
      return Long.parseLong(pipeCreationTime);
    } catch (final NumberFormatException e) {
      return Long.MIN_VALUE;
    }
  }

  @Override
  public synchronized void handleExit() {
    clearPipeReceiverRuntime();

    if (writingFileWriter != null) {
      try {
        writingFileWriter.close();
        LOGGER.info(PipeMessages.RECEIVER_EXIT_WRITER_CLOSED, receiverId.get());
      } catch (Exception e) {
        LOGGER.warn(PipeMessages.RECEIVER_EXIT_CLOSE_WRITER_ERROR, receiverId.get(), e);
      }
      writingFileWriter = null;
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(PipeMessages.RECEIVER_EXIT_WRITER_NULL, receiverId.get());
      }
    }

    if (writingFile != null) {
      try {
        RetryUtils.retryOnException(() -> FileUtils.delete(writingFile));
        LOGGER.info(
            PipeMessages.RECEIVER_EXIT_FILE_DELETED, receiverId.get(), writingFile.getPath());
      } catch (Exception e) {
        LOGGER.warn(
            PipeMessages.RECEIVER_EXIT_DELETE_FILE_ERROR,
            receiverId.get(),
            writingFile.getPath(),
            e);
      }
      writingFile = null;
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(PipeMessages.RECEIVER_EXIT_FILE_NULL, receiverId.get());
      }
    }

    // Clear the original receiver file dir if exists
    if (receiverFileDirWithIdSuffix.get() != null) {
      if (receiverFileDirWithIdSuffix.get().exists()) {
        try {
          RetryUtils.retryOnException(
              () -> {
                FileUtils.deleteDirectory(receiverFileDirWithIdSuffix.get());
                return null;
              });
          LOGGER.info(
              PipeMessages.RECEIVER_EXIT_DIR_DELETED,
              receiverId.get(),
              receiverFileDirWithIdSuffix.get().getPath());
        } catch (Exception e) {
          LOGGER.warn(
              PipeMessages.RECEIVER_EXIT_DELETE_DIR_ERROR,
              receiverId.get(),
              receiverFileDirWithIdSuffix.get().getPath(),
              e);
        }
      } else {
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(
              PipeMessages.RECEIVER_EXIT_DIR_NOT_EXIST,
              receiverId.get(),
              receiverFileDirWithIdSuffix.get().getPath());
        }
      }
      receiverFileDirWithIdSuffix.set(null);
    } else {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(PipeMessages.RECEIVER_EXIT_DIR_NULL, receiverId.get());
      }
    }

    // Close the session
    closeSession();

    // Do not keep the credentials or the identity of a finished transfer, so that a reused
    // receiver object can never answer an unauthenticated request with them.
    username = null;
    password = null;
    userEntity = null;
    hasPipeHandshakeCredential = false;

    LOGGER.info(PipeMessages.RECEIVER_EXITED, receiverId.get());

    if (originalThreadName != null) {
      Thread.currentThread().setName(originalThreadName);
    }
  }

  protected abstract void closeSession();
}
