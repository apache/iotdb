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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.mqtt.i18n.MqttMessages;

import io.netty.buffer.ByteBuf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.file.Files;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hands MQTT messages on a configured topic prefix to active loading. Every such message must be a
 * complete TsFile; it is written to an incoming file and passed to {@link
 * LoadUtil#loadFilesToActiveDir}, which checks the TsFile magic, stages the file and publishes it
 * into the active loading directory under the publishing user, so the file is loaded with that
 * user's permissions. The handler never decodes the TsFile and never inserts data itself.
 */
public class TsFileTopicHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(TsFileTopicHandler.class);

  private static final int MAX_CLIENT_ID_LENGTH = 64;
  private static final AtomicLong COUNTER = new AtomicLong();

  private final String topicPrefix;
  private final File incomingDir;

  public TsFileTopicHandler(final String topicPrefix, final File incomingDir) {
    this.topicPrefix = topicPrefix == null ? "" : topicPrefix;
    this.incomingDir = incomingDir;
    removeLeftovers(incomingDir);
  }

  /** Removes incoming files left behind by a crash between writing and handing over. */
  private static void removeLeftovers(final File incomingDir) {
    final File[] leftovers =
        incomingDir == null ? null : incomingDir.listFiles((dir, name) -> name.endsWith(".tsfile"));
    if (leftovers == null) {
      return;
    }
    for (final File leftover : leftovers) {
      try {
        Files.deleteIfExists(leftover.toPath());
      } catch (final Exception ignored) {
        // a leftover that cannot be deleted now is tried again at the next start
      }
    }
  }

  /** True when the topic is the prefix or below it; always false when the prefix is empty. */
  public boolean matches(final String topic) {
    if (topicPrefix.isEmpty() || topic == null) {
      return false;
    }
    return topic.equals(topicPrefix) || topic.startsWith(topicPrefix + "/");
  }

  /**
   * Writes the payload to an incoming file and hands it to active loading as {@code userName}.
   * Returns false, after logging the reason, when the message was dropped; never throws.
   */
  public boolean handOver(
      final String clientId, final String userName, final String topic, final ByteBuf payload) {
    if (!IoTDBDescriptor.getInstance().getConfig().getLoadActiveListeningEnable()) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_LOAD_DISABLED);
    }
    if (CommonDescriptor.getInstance().getConfig().isReadOnly()) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_READ_ONLY);
    }
    if (userName == null || userName.isEmpty()) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_NO_USER);
    }

    File file = null;
    boolean handedOver = false;
    try {
      Files.createDirectories(incomingDir.toPath());
      file =
          new File(
              incomingDir,
              incomingFileName(clientId, System.currentTimeMillis(), COUNTER.incrementAndGet()));
      final byte[] bytes = new byte[payload.readableBytes()];
      payload.getBytes(payload.readerIndex(), bytes);
      try (FileOutputStream out = new FileOutputStream(file)) {
        out.write(bytes);
        out.getFD().sync();
      }
      handedOver =
          LoadUtil.loadFilesToActiveDir(
              Collections.singletonMap(ActiveLoadPathHelper.USER_KEY, userName),
              Collections.singletonList(file.getAbsolutePath()),
              true);
      if (!handedOver) {
        return drop(clientId, topic, MqttMessages.TSFILE_REASON_LOAD_REFUSED);
      }
      LOGGER.debug(MqttMessages.TSFILE_MESSAGE_HANDED_OVER, clientId, topic, file.getName());
      return true;
    } catch (final Exception e) {
      return drop(clientId, topic, e.getMessage());
    } finally {
      if (!handedOver && file != null) {
        try {
          Files.deleteIfExists(file.toPath());
        } catch (final Exception ignored) {
          // the incoming directory is only a hand-over area; a leftover file is harmless
        }
      }
    }
  }

  /**
   * The incoming directory next to the first active loading directory ({@code
   * <parent>/mqtt-incoming}), so it is resolved against the IoTDB home like that directory and
   * usually on the same disk, where the hand-over is a hard link instead of a copy.
   */
  public static File defaultIncomingDir(final String[] loadActiveListeningDirs) {
    return new File(
        new File(loadActiveListeningDirs[0]).getAbsoluteFile().getParentFile(), "mqtt-incoming");
  }

  /**
   * File name for an incoming message: the client ID with every character outside {@code
   * [A-Za-z0-9_-]} replaced by {@code _}, cut to 64 characters, then {@code
   * -<timeMs>-<counter>.tsfile}.
   */
  static String incomingFileName(final String clientId, final long timeMs, final long counter) {
    String safe = clientId == null ? "" : clientId.replaceAll("[^A-Za-z0-9_-]", "_");
    if (safe.length() > MAX_CLIENT_ID_LENGTH) {
      safe = safe.substring(0, MAX_CLIENT_ID_LENGTH);
    }
    return safe + "-" + timeMs + "-" + counter + ".tsfile";
  }

  private static boolean drop(final String clientId, final String topic, final String reason) {
    LOGGER.warn(MqttMessages.TSFILE_MESSAGE_DROPPED, clientId, topic, reason);
    return false;
  }
}
