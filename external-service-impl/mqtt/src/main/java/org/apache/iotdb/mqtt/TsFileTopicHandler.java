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
import org.apache.iotdb.db.storageengine.load.config.LoadTsFileConfigurator;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.mqtt.i18n.MqttMessages;

import io.netty.buffer.ByteBuf;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Hands MQTT messages on a configured topic prefix to active loading. The handler never decodes the
 * TsFile and never inserts data itself.
 *
 * <p>Topics: a message on the prefix or on a topic below it ({@code <prefix>/...}) is handled here.
 * Further topic levels are ignored, except that topics whose first level below the prefix starts
 * with {@code $} ({@code <prefix>/$...}) are reserved for future versions and dropped.
 *
 * <p>Payload contract:
 *
 * <ul>
 *   <li>a payload that starts with the TsFile magic must be a complete TsFile (it also ends with
 *       the magic); an incomplete one is dropped;
 *   <li>a payload that does not start with the TsFile magic is reserved for future versions (for
 *       example a split protocol for files larger than one message) and dropped by this version.
 * </ul>
 *
 * <p>A complete TsFile is written to a staging file next to an active loading directory chosen for
 * each message by the load disk selector, and passed to {@link LoadUtil#loadFilesToActiveDir},
 * which publishes it into the active loading directory under the publishing user, so the file is
 * loaded with that user's permissions.
 */
public class TsFileTopicHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(TsFileTopicHandler.class);

  /** Name of the staging directory next to each active loading directory. */
  static final String STAGING_DIR_NAME = "mqtt-tsfile-staging";

  private static final String STAGING_FILE_PREFIX = "mqtt-";
  private static final String STAGING_FILE_SUFFIX = ".tsfile";

  /** Staging file names written by this handler; only such files are removed at startup. */
  private static final Pattern STAGING_FILE_PATTERN =
      Pattern.compile("mqtt-[A-Za-z0-9_-]*-[0-9]+-[0-9]+\\.tsfile");

  private static final int MAX_CLIENT_ID_LENGTH = 64;

  private static final byte[] TSFILE_MAGIC =
      TSFileConfig.MAGIC_STRING.getBytes(StandardCharsets.UTF_8);

  /** Number of staging files created so far; keeps staging file names unique. */
  private static final AtomicLong STAGING_FILE_COUNT = new AtomicLong();

  /** How a payload is treated under the payload contract. */
  enum PayloadKind {
    /** Starts and ends with the TsFile magic: handed to active loading. */
    COMPLETE_TSFILE,
    /** Starts with the TsFile magic but is not a complete TsFile: dropped. */
    INCOMPLETE_TSFILE,
    /** Does not start with the TsFile magic: reserved for future versions, dropped. */
    RESERVED
  }

  private final String topicPrefix;
  private final long tabletConversionThresholdBytes;

  /**
   * @param topicPrefix the configured {@code mqtt_tsfile_topic_prefix}; empty or null: off
   * @param tabletConversionThresholdBytes passed as the {@code tablet-conversion-threshold} load
   *     attribute with every hand-over; negative: not passed
   * @throws IllegalArgumentException when the prefix contains {@code +}, {@code #} or an empty
   *     topic level
   */
  public TsFileTopicHandler(final String topicPrefix, final long tabletConversionThresholdBytes) {
    this.topicPrefix = normalizeTopicPrefix(topicPrefix);
    this.tabletConversionThresholdBytes = tabletConversionThresholdBytes;
    if (this.topicPrefix.isEmpty()) {
      return;
    }
    LOGGER.info(MqttMessages.TSFILE_TOPIC_PREFIX, this.topicPrefix);
    for (final String activeLoadDir :
        IoTDBDescriptor.getInstance().getConfig().getLoadActiveListeningDirs()) {
      removeLeftovers(stagingDirFor(new File(activeLoadDir)));
    }
  }

  /**
   * The effective prefix: trimmed and without a trailing {@code /}; empty when off.
   *
   * @throws IllegalArgumentException when the prefix contains {@code +}, {@code #} or an empty
   *     topic level
   */
  static String normalizeTopicPrefix(final String configured) {
    final String trimmed = configured == null ? "" : configured.trim();
    if (trimmed.isEmpty()) {
      return "";
    }
    final String prefix =
        trimmed.endsWith("/") ? trimmed.substring(0, trimmed.length() - 1) : trimmed;
    if (prefix.contains("+") || prefix.contains("#")) {
      throw invalidPrefix(configured, MqttMessages.TSFILE_TOPIC_PREFIX_WILDCARD);
    }
    for (final String level : prefix.split("/", -1)) {
      if (level.isEmpty()) {
        throw invalidPrefix(configured, MqttMessages.TSFILE_TOPIC_PREFIX_EMPTY_LEVEL);
      }
    }
    return prefix;
  }

  private static IllegalArgumentException invalidPrefix(
      final String configured, final String reason) {
    return new IllegalArgumentException(
        String.format(MqttMessages.TSFILE_TOPIC_PREFIX_INVALID, configured, reason));
  }

  /** Removes staging files left behind by a crash between writing and handing over. */
  private static void removeLeftovers(final File stagingDir) {
    final File[] leftovers =
        stagingDir.listFiles(
            (dir, name) -> isStagingFileName(name) && new File(dir, name).isFile());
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

  /** The effective topic prefix; empty when off. */
  public String getTopicPrefix() {
    return topicPrefix;
  }

  /**
   * True when the topic is the prefix or below it, including reserved topics, which {@link
   * #handOver} drops; always false when the prefix is empty.
   */
  public boolean matches(final String topic) {
    if (topicPrefix.isEmpty() || topic == null) {
      return false;
    }
    return topic.equals(topicPrefix) || topic.startsWith(topicPrefix + "/");
  }

  /** True when the first topic level below the prefix starts with {@code $}. */
  boolean isReserved(final String topic) {
    return matches(topic) && topic.startsWith(topicPrefix + "/$");
  }

  /** Classifies a payload under the payload contract without changing its reader index. */
  static PayloadKind classifyPayload(final ByteBuf payload) {
    final int start = payload.readerIndex();
    final int size = payload.readableBytes();
    if (!hasMagicAt(payload, start, size)) {
      return PayloadKind.RESERVED;
    }
    // head magic, version byte, ..., tail magic
    if (size < 2 * TSFILE_MAGIC.length + 1
        || !hasMagicAt(payload, start + size - TSFILE_MAGIC.length, TSFILE_MAGIC.length)) {
      return PayloadKind.INCOMPLETE_TSFILE;
    }
    return PayloadKind.COMPLETE_TSFILE;
  }

  private static boolean hasMagicAt(final ByteBuf payload, final int index, final int available) {
    if (available < TSFILE_MAGIC.length) {
      return false;
    }
    for (int i = 0; i < TSFILE_MAGIC.length; i++) {
      if (payload.getByte(index + i) != TSFILE_MAGIC[i]) {
        return false;
      }
    }
    return true;
  }

  /**
   * Writes the payload to a staging file and hands it to active loading as {@code userName}.
   * Returns false, after logging the reason, when the message was dropped; never throws.
   */
  public boolean handOver(
      final String clientId, final String userName, final String topic, final ByteBuf payload) {
    if (isReserved(topic)) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_RESERVED_TOPIC, null);
    }
    if (!IoTDBDescriptor.getInstance().getConfig().getLoadActiveListeningEnable()) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_LOAD_DISABLED, null);
    }
    if (CommonDescriptor.getInstance().getConfig().isReadOnly()) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_READ_ONLY, null);
    }
    if (userName == null || userName.isEmpty()) {
      return drop(clientId, topic, MqttMessages.TSFILE_REASON_NO_USER, null);
    }
    final int size = payload.readableBytes();
    switch (classifyPayload(payload)) {
      case RESERVED:
        return drop(
            clientId,
            topic,
            String.format(MqttMessages.TSFILE_REASON_RESERVED_PAYLOAD, size),
            null);
      case INCOMPLETE_TSFILE:
        return drop(
            clientId, topic, String.format(MqttMessages.TSFILE_REASON_INCOMPLETE, size), null);
      case COMPLETE_TSFILE:
      default:
        break;
    }

    final File stagingDir;
    try {
      final File activeLoadDir = LoadUtil.selectActiveLoadDirectory();
      if (activeLoadDir == null) {
        return drop(
            clientId, topic, String.format(MqttMessages.TSFILE_REASON_NO_STAGING_DIR, size), null);
      }
      stagingDir = stagingDirFor(activeLoadDir);
    } catch (final Exception e) {
      return drop(
          clientId, topic, String.format(MqttMessages.TSFILE_REASON_NO_STAGING_DIR, size), e);
    }

    File file = null;
    boolean handedOver = false;
    try {
      Files.createDirectories(stagingDir.toPath());
      file =
          new File(
              stagingDir,
              stagingFileName(
                  clientId, System.currentTimeMillis(), STAGING_FILE_COUNT.incrementAndGet()));
      writeAndSync(payload, file);
      handedOver =
          LoadUtil.loadFilesToActiveDir(
              loadAttributes(userName), Collections.singletonList(file.getAbsolutePath()), true);
      if (!handedOver) {
        return drop(clientId, topic, MqttMessages.TSFILE_REASON_LOAD_REFUSED, null);
      }
      LOGGER.debug(MqttMessages.TSFILE_MESSAGE_HANDED_OVER, clientId, topic, file.getName());
      return true;
    } catch (final Exception e) {
      return drop(
          clientId, topic, String.format(MqttMessages.TSFILE_REASON_HAND_OVER_FAILED, size), e);
    } finally {
      if (!handedOver && file != null) {
        try {
          Files.deleteIfExists(file.toPath());
        } catch (final Exception ignored) {
          // the staging directory is only a hand-over area; a leftover is removed at the next start
        }
      }
    }
  }

  private Map<String, String> loadAttributes(final String userName) {
    final Map<String, String> attributes = new LinkedHashMap<>();
    attributes.put(ActiveLoadPathHelper.USER_KEY, userName);
    if (tabletConversionThresholdBytes >= 0) {
      attributes.put(
          LoadTsFileConfigurator.TABLET_CONVERSION_THRESHOLD_KEY,
          Long.toString(tabletConversionThresholdBytes));
    }
    return attributes;
  }

  /** Writes the readable bytes of the payload to a new file without copying them to the heap. */
  private static void writeAndSync(final ByteBuf payload, final File file) throws Exception {
    try (FileChannel channel =
        FileChannel.open(file.toPath(), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
      int index = payload.readerIndex();
      int remaining = payload.readableBytes();
      long position = 0;
      while (remaining > 0) {
        final int written = payload.getBytes(index, channel, position, remaining);
        index += written;
        position += written;
        remaining -= written;
      }
      channel.force(true);
    }
  }

  /**
   * The staging directory for an active loading directory ({@code <parent>/mqtt-tsfile-staging}),
   * so it is resolved against the IoTDB home like that directory and usually on the same disk,
   * where the hand-over is a hard link instead of a copy.
   */
  static File stagingDirFor(final File activeLoadDir) {
    return new File(activeLoadDir.getAbsoluteFile().getParentFile(), STAGING_DIR_NAME);
  }

  /**
   * File name for a staging file: {@code mqtt-}, the client ID with every character outside {@code
   * [A-Za-z0-9_-]} replaced by {@code _} and cut to 64 characters, then {@code
   * -<timeMs>-<count>.tsfile}.
   */
  static String stagingFileName(final String clientId, final long timeMs, final long count) {
    String safe = clientId == null ? "" : clientId.replaceAll("[^A-Za-z0-9_-]", "_");
    if (safe.length() > MAX_CLIENT_ID_LENGTH) {
      safe = safe.substring(0, MAX_CLIENT_ID_LENGTH);
    }
    return STAGING_FILE_PREFIX + safe + "-" + timeMs + "-" + count + STAGING_FILE_SUFFIX;
  }

  /** True for the names {@link #stagingFileName} produces. */
  static boolean isStagingFileName(final String name) {
    return STAGING_FILE_PATTERN.matcher(name).matches();
  }

  private static boolean drop(
      final String clientId, final String topic, final String reason, final Exception cause) {
    if (cause == null) {
      LOGGER.warn(MqttMessages.TSFILE_MESSAGE_DROPPED, clientId, topic, reason);
    } else {
      LOGGER.warn(MqttMessages.TSFILE_MESSAGE_DROPPED, clientId, topic, reason, cause);
    }
    return false;
  }
}
