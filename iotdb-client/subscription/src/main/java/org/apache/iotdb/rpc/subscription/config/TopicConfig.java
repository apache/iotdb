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

package org.apache.iotdb.rpc.subscription.config;

import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.subscription.i18n.SubscriptionMessages;

import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class TopicConfig extends PipeParameters {

  private static final AtomicLong NEXT_FILTER_VERSION = new AtomicLong();

  // DataNode-local revision. It is not part of the serialized topic attributes.
  private long filterVersion = NEXT_FILTER_VERSION.incrementAndGet();

  private static final Set<String> MODE_VALUE_SET;
  private static final Set<String> REALTIME_MODE_VALUE_SET;
  private static final Set<String> ORDER_MODE_VALUE_SET;

  static {
    final Set<String> modes = new HashSet<>(3);
    modes.add(TopicConstant.MODE_SNAPSHOT_VALUE);
    modes.add(TopicConstant.MODE_INITIAL_VALUE);
    modes.add(TopicConstant.MODE_INCREMENTAL_VALUE);
    MODE_VALUE_SET = Collections.unmodifiableSet(modes);

    final Set<String> realtimeModes = new HashSet<>(2);
    realtimeModes.add(TopicConstant.REALTIME_MODE_STREAM_VALUE);
    realtimeModes.add(TopicConstant.REALTIME_MODE_BATCH_VALUE);
    REALTIME_MODE_VALUE_SET = Collections.unmodifiableSet(realtimeModes);

    final Set<String> orderModes = new HashSet<>(3);
    orderModes.add(TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    orderModes.add(TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE);
    orderModes.add(TopicConstant.ORDER_MODE_PER_WRITER_VALUE);
    ORDER_MODE_VALUE_SET = Collections.unmodifiableSet(orderModes);
  }

  public TopicConfig() {
    super(Collections.emptyMap());
  }

  public TopicConfig(final Map<String, String> attributes) {
    super(TopicProperty.normalizeAttributes(attributes));
  }

  public TopicConfig(final TopicConfig config) {
    super(new HashMap<>(config.getAttribute()));
    filterVersion = config.filterVersion;
  }

  public long getFilterVersion() {
    return filterVersion;
  }

  /** Called before publishing replacement topic metadata on a DataNode. */
  public void inheritFilterVersion(final TopicConfig previousConfig) {
    if (previousConfig != null) {
      filterVersion =
          getFilteringAttributes().equals(previousConfig.getFilteringAttributes())
              ? previousConfig.filterVersion
              : NEXT_FILTER_VERSION.incrementAndGet();
    }
  }

  private Map<TopicProperty, String> getFilteringAttributes() {
    final Map<TopicProperty, String> result = new EnumMap<>(TopicProperty.class);
    attributes.forEach(
        (key, value) -> {
          final TopicProperty property = TopicProperty.fromKey(key);
          if (property != null && property.isFilteringProperty()) {
            result.put(property, value);
          }
        });
    return result;
  }

  // TODO: hide from the client
  // refer to org.apache.iotdb.commons.pipe.config.constant.SystemConstant
  private static final String SQL_DIALECT_KEY = "__system.sql-dialect";
  private static final String SQL_DIALECT_TREE_VALUE = "tree";
  private static final String SQL_DIALECT_TABLE_VALUE = "table";

  private static final Map<String, String> REALTIME_BATCH_MODE_CONFIG =
      Collections.singletonMap(
          TopicConstant.REALTIME_MODE_KEY, TopicConstant.REALTIME_MODE_BATCH_VALUE);
  private static final Map<String, String> REALTIME_STREAM_MODE_CONFIG =
      Collections.singletonMap(
          TopicConstant.REALTIME_MODE_KEY, TopicConstant.REALTIME_MODE_STREAM_VALUE);

  private static final Map<String, String> SINK_TABLET_FORMAT_CONFIG =
      Collections.singletonMap("format", "tablet");
  private static final Map<String, String> SINK_TS_FILE_FORMAT_CONFIG =
      Collections.singletonMap("format", "tsfile");
  private static final Map<String, String> SINK_HYBRID_FORMAT_CONFIG =
      Collections.singletonMap("format", "hybrid");

  private static final String LEGACY_FORMAT_TS_FILE_HANDLER_VALUE = "TsFileHandler";

  private static final Map<String, String> SNAPSHOT_MODE_CONFIG =
      Collections.singletonMap("mode", TopicConstant.MODE_SNAPSHOT_VALUE);
  // Pipe source still uses the legacy "live" value for the initial (full + incremental) topic
  // mode.
  private static final Map<String, String> INITIAL_MODE_CONFIG =
      Collections.singletonMap("mode", TopicConstant.LEGACY_MODE_LIVE_VALUE);

  private static final Map<String, String> STRICT_MODE_CONFIG =
      Collections.singletonMap("mode.strict", "true");

  private static final Set<String> LOOSE_RANGE_KEY_SET;

  static {
    final Set<String> set = new HashSet<>(2);
    set.add("history.loose-range");
    set.add("realtime.loose-range");
    LOOSE_RANGE_KEY_SET = Collections.unmodifiableSet(set);
  }

  /////////////////////////////// de/ser ///////////////////////////////

  public void serialize(final DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(attributes, stream);
  }

  public static TopicConfig deserialize(final ByteBuffer buffer) {
    return new TopicConfig(ReadWriteIOUtils.readMap(buffer));
  }

  /////////////////////////////// utilities ///////////////////////////////

  public boolean isTableTopic() {
    return SQL_DIALECT_TABLE_VALUE.equalsIgnoreCase(
        attributes.getOrDefault(SQL_DIALECT_KEY, SQL_DIALECT_TREE_VALUE));
  }

  public String getMode() {
    return normalizeMode(
        attributes.getOrDefault(TopicConstant.MODE_KEY, TopicConstant.MODE_DEFAULT_VALUE));
  }

  public boolean isSnapshotMode() {
    return TopicConstant.MODE_SNAPSHOT_VALUE.equalsIgnoreCase(getMode());
  }

  public boolean isInitialMode() {
    return TopicConstant.MODE_INITIAL_VALUE.equalsIgnoreCase(getMode());
  }

  public boolean isIncrementalMode() {
    return TopicConstant.MODE_INCREMENTAL_VALUE.equalsIgnoreCase(getMode());
  }

  public boolean isProgressRetainedAfterUnsubscribe() {
    return Boolean.parseBoolean(
        getStringIgnoreCase(
                TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY,
                TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_DEFAULT_VALUE)
            .trim());
  }

  /**
   * @deprecated Use {@link #isInitialMode()}.
   */
  @Deprecated
  public boolean isLiveMode() {
    return isInitialMode();
  }

  /**
   * @deprecated Use {@link #isIncrementalMode()}.
   */
  @Deprecated
  public boolean isConsensusMode() {
    return isIncrementalMode();
  }

  public static boolean isValidMode(final String mode) {
    return MODE_VALUE_SET.contains(normalizeMode(mode));
  }

  public static String normalizeMode(final String mode) {
    if (mode == null) {
      return TopicConstant.MODE_DEFAULT_VALUE;
    }

    final String normalizedMode = mode.trim().toLowerCase(Locale.ROOT);
    switch (normalizedMode) {
      case TopicConstant.LEGACY_MODE_LIVE_VALUE:
        return TopicConstant.MODE_INITIAL_VALUE;
      case TopicConstant.LEGACY_MODE_CONSENSUS_VALUE:
        return TopicConstant.MODE_INCREMENTAL_VALUE;
      default:
        return normalizedMode;
    }
  }

  public String getRealtimeMode() {
    return normalizeRealtimeMode(
        getStringIgnoreCase(
            TopicConstant.REALTIME_MODE_KEY, TopicConstant.REALTIME_MODE_DEFAULT_VALUE));
  }

  public String getEffectiveRealtimeMode() {
    final String realtimeMode = getRealtimeMode();
    return isValidRealtimeMode(realtimeMode)
        ? realtimeMode
        : TopicConstant.REALTIME_MODE_DEFAULT_VALUE;
  }

  public static boolean isValidRealtimeMode(final String realtimeMode) {
    return REALTIME_MODE_VALUE_SET.contains(normalizeRealtimeMode(realtimeMode));
  }

  public static String normalizeRealtimeMode(final String realtimeMode) {
    return realtimeMode == null
        ? TopicConstant.REALTIME_MODE_DEFAULT_VALUE
        : realtimeMode.trim().toLowerCase(Locale.ROOT);
  }

  public String getOrderMode() {
    return normalizeOrderMode(
        attributes.getOrDefault(
            TopicConstant.ORDER_MODE_KEY, TopicConstant.ORDER_MODE_DEFAULT_VALUE));
  }

  public static boolean isValidOrderMode(final String orderMode) {
    return ORDER_MODE_VALUE_SET.contains(normalizeOrderMode(orderMode));
  }

  /**
   * Returns the topic's recycle timeout in milliseconds, or null to use the server config. A zero
   * or negative timeout disables automatic recycling of uncommitted events.
   */
  public Long getRecycleUncommittedEventIntervalMs() {
    return containsKeyIgnoreCase(TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY)
        ? Long.parseLong(
            getStringIgnoreCase(TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY, "").trim())
        : null;
  }

  public static String normalizeOrderMode(final String orderMode) {
    return orderMode == null
        ? TopicConstant.ORDER_MODE_DEFAULT_VALUE
        : orderMode.trim().toLowerCase();
  }

  /////////////////////////////// extractor attributes mapping ///////////////////////////////

  public Map<String, String> getAttributeWithSqlDialect() {
    return Collections.singletonMap(
        SQL_DIALECT_KEY, attributes.getOrDefault(SQL_DIALECT_KEY, SQL_DIALECT_TREE_VALUE));
  }

  public Map<String, String> getAttributesWithSourcePathOrPattern() {
    if (attributes.containsKey(TopicConstant.PATTERN_KEY)) {
      return Collections.singletonMap(
          TopicConstant.PATTERN_KEY, attributes.get(TopicConstant.PATTERN_KEY));
    }

    return Collections.singletonMap(
        TopicConstant.PATH_KEY,
        attributes.getOrDefault(TopicConstant.PATH_KEY, TopicConstant.PATH_DEFAULT_VALUE));
  }

  public Map<String, String> getAttributesWithSourceDatabaseAndTableName() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        TopicConstant.DATABASE_KEY,
        this.attributes.getOrDefault(
            TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE));
    attributes.put(
        TopicConstant.TABLE_KEY,
        this.attributes.getOrDefault(TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE));
    return attributes;
  }

  public Map<String, String> getAttributesWithSourceColumnFilter() {
    return Collections.singletonMap(TopicConstant.COLUMN_FILTER_KEY, getColumnFilter());
  }

  public String getColumnFilter() {
    return getStringIgnoreCase(
        TopicConstant.COLUMN_FILTER_KEY, TopicConstant.COLUMN_FILTER_DEFAULT_VALUE);
  }

  public boolean hasColumnFilter() {
    return containsKeyIgnoreCase(TopicConstant.COLUMN_FILTER_KEY);
  }

  public boolean isColumnFilterTrivial() {
    return TopicConstant.COLUMN_FILTER_DEFAULT_VALUE.equalsIgnoreCase(getColumnFilter().trim());
  }

  public Map<String, String> getAttributesWithSourceTagFilter() {
    return Collections.singletonMap(TopicConstant.TAG_FILTER_KEY, getTagFilter());
  }

  public String getTagFilter() {
    return getStringIgnoreCase(
        TopicConstant.TAG_FILTER_KEY, TopicConstant.TAG_FILTER_DEFAULT_VALUE);
  }

  public boolean hasTagFilter() {
    return containsKeyIgnoreCase(TopicConstant.TAG_FILTER_KEY);
  }

  public boolean isTagFilterTrivial() {
    return TopicConstant.TAG_FILTER_DEFAULT_VALUE.equalsIgnoreCase(getTagFilter().trim());
  }

  public Map<String, String> getAttributesWithSourceTimeRange() {
    final Map<String, String> attributesWithTimeRange = new HashMap<>();

    // there should be no TopicConstant.NOW_TIME_VALUE here
    attributesWithTimeRange.put(
        TopicConstant.START_TIME_KEY,
        attributes.getOrDefault(TopicConstant.START_TIME_KEY, String.valueOf(Long.MIN_VALUE)));
    attributesWithTimeRange.put(
        TopicConstant.END_TIME_KEY,
        attributes.getOrDefault(TopicConstant.END_TIME_KEY, String.valueOf(Long.MAX_VALUE)));

    return attributesWithTimeRange;
  }

  public Map<String, String> getAttributesWithSourceRealtimeMode() {
    return TopicConstant.REALTIME_MODE_BATCH_VALUE.equals(getRealtimeMode())
        ? REALTIME_BATCH_MODE_CONFIG
        : REALTIME_STREAM_MODE_CONFIG;
  }

  public Map<String, String> getAttributesWithSourceMode() {
    if (isIncrementalMode()) {
      throw new IllegalArgumentException(
          SubscriptionMessages
              .EXCEPTION_INCREMENTAL_MODE_TOPIC_SHOULD_NOT_GENERATE_PIPE_SOURCE_ATTRIBUTES_09D75393);
    }
    return isSnapshotMode() ? SNAPSHOT_MODE_CONFIG : INITIAL_MODE_CONFIG;
  }

  public Map<String, String> getAttributesWithSourceLooseRangeOrStrict() {
    if (attributes.containsKey(TopicConstant.LOOSE_RANGE_KEY)
        && !attributes.containsKey(TopicConstant.STRICT_KEY)) {
      // for forwards compatibility
      final String looseRangeValue =
          attributes.getOrDefault(
              TopicConstant.LOOSE_RANGE_KEY, TopicConstant.LOOSE_RANGE_DEFAULT_VALUE);
      final String pipeLooseRangeValue =
          looseRangeValue != null && Boolean.parseBoolean(looseRangeValue.trim())
              ? TopicConstant.LOOSE_RANGE_ALL_VALUE
              : looseRangeValue;
      return LOOSE_RANGE_KEY_SET.stream()
          .collect(Collectors.toMap(key -> key, key -> pipeLooseRangeValue));
    } else {
      // only consider strict
      return Collections.singletonMap(
          TopicConstant.STRICT_KEY,
          attributes.getOrDefault(TopicConstant.STRICT_KEY, TopicConstant.STRICT_DEFAULT_VALUE));
    }
  }

  public Map<String, String> getAttributesWithSourcePrefix() {
    final Map<String, String> attributesWithProcessorPrefix = new HashMap<>();
    attributes.forEach(
        (key, value) -> {
          if (key != null) {
            final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
            if ((normalizedKey.startsWith("source") || normalizedKey.startsWith("extractor"))
                && !TopicConstant.SOURCE_REALTIME_MODE_KEY.equalsIgnoreCase(key.trim())
                && !TopicConstant.EXTRACTOR_REALTIME_MODE_KEY.equalsIgnoreCase(key.trim())) {
              attributesWithProcessorPrefix.put(key, value);
            }
          }
        });
    return attributesWithProcessorPrefix;
  }

  /////////////////////////////// processor attributes mapping ///////////////////////////////

  public Map<String, String> getAttributesWithProcessorPrefix() {
    final Map<String, String> attributesWithProcessorPrefix = new HashMap<>();
    attributes.forEach(
        (key, value) -> {
          if (key != null && key.trim().toLowerCase(Locale.ROOT).startsWith("processor")) {
            attributesWithProcessorPrefix.put(key, value);
          }
        });
    return attributesWithProcessorPrefix;
  }

  /////////////////////////////// connector attributes mapping ///////////////////////////////

  public boolean isRecordFormat() {
    return isRecordFormat(
        attributes.getOrDefault(TopicConstant.FORMAT_KEY, TopicConstant.FORMAT_DEFAULT_VALUE));
  }

  private boolean isTsFileFormat() {
    return isTsFileFormat(
        attributes.getOrDefault(TopicConstant.FORMAT_KEY, TopicConstant.FORMAT_DEFAULT_VALUE));
  }

  public Map<String, String> getAttributesWithSinkFormat() {
    // refer to
    // org.apache.iotdb.db.pipe.agent.task.connection.PipeEventCollector.parseAndCollectEvent(org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent)
    return isTsFileFormat() ? SINK_TS_FILE_FORMAT_CONFIG : SINK_TABLET_FORMAT_CONFIG;
  }

  private static boolean isTsFileFormat(final String formatValue) {
    return TopicConstant.FORMAT_TS_FILE_VALUE.equalsIgnoreCase(formatValue)
        || TopicConstant.FORMAT_TS_FILE_HANDLER_VALUE.equalsIgnoreCase(formatValue)
        || LEGACY_FORMAT_TS_FILE_HANDLER_VALUE.equalsIgnoreCase(formatValue);
  }

  private static boolean isRecordFormat(final String formatValue) {
    return TopicConstant.FORMAT_RECORD_HANDLER_VALUE.equalsIgnoreCase(formatValue)
        || TopicConstant.FORMAT_SESSION_DATA_SETS_HANDLER_VALUE.equalsIgnoreCase(formatValue);
  }

  public Map<String, String> getAttributesWithSinkPrefix() {
    final Map<String, String> attributesWithProcessorPrefix = new HashMap<>();
    attributes.forEach(
        (key, value) -> {
          if (key != null) {
            final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
            if (normalizedKey.startsWith("sink") || normalizedKey.startsWith("connector")) {
              attributesWithProcessorPrefix.put(key, value);
            }
          }
        });
    return attributesWithProcessorPrefix;
  }

  private boolean containsKeyIgnoreCase(final String expectedKey) {
    return TopicProperty.containsAttribute(attributes, expectedKey);
  }

  private String getStringIgnoreCase(final String expectedKey, final String defaultValue) {
    return TopicProperty.getAttributeValue(attributes, expectedKey, defaultValue);
  }
}
