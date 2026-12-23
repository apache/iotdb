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

package org.apache.iotdb.commons.pipe.config.constant;

import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class PipeSourceConstant {

  public static final String EXTRACTOR_KEY = "extractor";
  public static final String SOURCE_KEY = "source";

  public static final String EXTRACTOR_CAPTURE_TREE_KEY = "extractor.capture.tree";
  public static final String SOURCE_CAPTURE_TREE_KEY = "source.capture.tree";
  public static final String EXTRACTOR_CAPTURE_TABLE_KEY = "extractor.capture.table";
  public static final String SOURCE_CAPTURE_TABLE_KEY = "source.capture.table";

  public static final String EXTRACTOR_INCLUSION_KEY = "extractor.inclusion";
  public static final String SOURCE_INCLUSION_KEY = "source.inclusion";
  public static final String EXTRACTOR_INCLUSION_DEFAULT_VALUE = "data.insert";

  public static final String EXTRACTOR_EXCLUSION_KEY = "extractor.inclusion.exclusion";
  public static final String SOURCE_EXCLUSION_KEY = "source.inclusion.exclusion";
  public static final String EXTRACTOR_EXCLUSION_DEFAULT_VALUE = "";

  public static final String EXTRACTOR_MODE_KEY = "extractor.mode";
  public static final String SOURCE_MODE_KEY = "source.mode";
  public static final String EXTRACTOR_MODE_QUERY_VALUE = "query";
  public static final String EXTRACTOR_MODE_SNAPSHOT_VALUE = "snapshot";
  public static final String EXTRACTOR_MODE_SUBSCRIBE_VALUE = "subscribe";
  public static final String EXTRACTOR_MODE_LIVE_VALUE = "live";
  public static final String EXTRACTOR_MODE_DEFAULT_VALUE = EXTRACTOR_MODE_LIVE_VALUE;

  public static final String EXTRACTOR_PATTERN_KEY = "extractor.pattern";
  public static final String SOURCE_PATTERN_KEY = "source.pattern";
  public static final String EXTRACTOR_PATTERN_INCLUSION_KEY = "extractor.pattern.inclusion";
  public static final String SOURCE_PATTERN_INCLUSION_KEY = "source.pattern.inclusion";
  public static final String EXTRACTOR_PATH_KEY = "extractor.path";
  public static final String SOURCE_PATH_KEY = "source.path";
  public static final String EXTRACTOR_PATH_INCLUSION_KEY = "extractor.path.inclusion";
  public static final String SOURCE_PATH_INCLUSION_KEY = "source.path.inclusion";
  public static final String EXTRACTOR_PATTERN_FORMAT_KEY = "extractor.pattern.format";
  public static final String SOURCE_PATTERN_FORMAT_KEY = "source.pattern.format";
  public static final String EXTRACTOR_PATTERN_FORMAT_PREFIX_VALUE = "prefix";
  public static final String EXTRACTOR_PATTERN_FORMAT_IOTDB_VALUE = "iotdb";
  public static final String EXTRACTOR_PATTERN_PREFIX_DEFAULT_VALUE = "root";
  public static final String EXTRACTOR_PATTERN_IOTDB_DEFAULT_VALUE = "root.**";
  public static final String EXTRACTOR_PATTERN_EXCLUSION_KEY = "extractor.pattern.exclusion";
  public static final String SOURCE_PATTERN_EXCLUSION_KEY = "source.pattern.exclusion";
  public static final String EXTRACTOR_PATH_EXCLUSION_KEY = "extractor.path.exclusion";
  public static final String SOURCE_PATH_EXCLUSION_KEY = "source.path.exclusion";

  public static final String EXTRACTOR_DATABASE_NAME_KEY = "extractor.database-name";
  public static final String SOURCE_DATABASE_NAME_KEY = "source.database-name";
  public static final String EXTRACTOR_TABLE_NAME_KEY = "extractor.table-name";
  public static final String SOURCE_TABLE_NAME_KEY = "source.table-name";
  public static final String EXTRACTOR_DATABASE_NAME_DEFAULT_VALUE = ".*";
  public static final String EXTRACTOR_TABLE_NAME_DEFAULT_VALUE = ".*";
  public static final String EXTRACTOR_DATABASE_KEY = "extractor.database";
  public static final String SOURCE_DATABASE_KEY = "source.database";
  public static final String EXTRACTOR_TABLE_KEY = "extractor.table";
  public static final String SOURCE_TABLE_KEY = "source.table";

  public static final String EXTRACTOR_FORWARDING_PIPE_REQUESTS_KEY =
      "extractor.forwarding-pipe-requests";
  public static final String SOURCE_FORWARDING_PIPE_REQUESTS_KEY =
      "source.forwarding-pipe-requests";
  public static final boolean EXTRACTOR_FORWARDING_PIPE_REQUESTS_DEFAULT_VALUE = true;
  public static final List<String> FORWARDING_PIPE_REQUESTS_KEYS =
      Collections.unmodifiableList(
          Arrays.asList(
              EXTRACTOR_FORWARDING_PIPE_REQUESTS_KEY, SOURCE_FORWARDING_PIPE_REQUESTS_KEY));

  public static final String EXTRACTOR_HISTORY_ENABLE_KEY = "extractor.history.enable";
  public static final String SOURCE_HISTORY_ENABLE_KEY = "source.history.enable";
  public static final boolean EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE = true;
  public static final String SOURCE_SKIP_ON_FAILED_CLOSE_KEY = "source.skip-on-failed-close";
  public static final boolean SOURCE_SKIP_ON_FAILED_CLOSE_DEFAULT_VALUE = false;
  public static final String EXTRACTOR_HISTORY_START_TIME_KEY = "extractor.history.start-time";
  public static final String SOURCE_HISTORY_START_TIME_KEY = "source.history.start-time";
  public static final String EXTRACTOR_HISTORY_END_TIME_KEY = "extractor.history.end-time";
  public static final String SOURCE_HISTORY_END_TIME_KEY = "source.history.end-time";
  public static final String EXTRACTOR_HISTORY_LOOSE_RANGE_KEY = "extractor.history.loose-range";
  public static final String SOURCE_HISTORY_LOOSE_RANGE_KEY = "source.history.loose-range";
  public static final String EXTRACTOR_HISTORY_LOOSE_RANGE_TIME_VALUE = "time";
  public static final String EXTRACTOR_HISTORY_LOOSE_RANGE_PATH_VALUE = "path";
  public static final String EXTRACTOR_HISTORY_LOOSE_RANGE_ALL_VALUE = "all";
  public static final String EXTRACTOR_HISTORY_LOOSE_RANGE_DEFAULT_VALUE = "";
  public static final String EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY =
      "extractor.history.tsfile.order-by-query-priority";
  public static final String SOURCE_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY =
      "source.history.tsfile.order-by-query-priority";
  public static final boolean EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_DEFAULT_VALUE = true;
  public static final String EXTRACTOR_MODS_ENABLE_KEY = "extractor.mods.enable";
  public static final String SOURCE_MODS_ENABLE_KEY = "source.mods.enable";
  public static final boolean EXTRACTOR_MODS_ENABLE_DEFAULT_VALUE = false;
  public static final String EXTRACTOR_MODS_KEY = "extractor.mods";
  public static final String SOURCE_MODS_KEY = "source.mods";
  public static final boolean EXTRACTOR_MODS_DEFAULT_VALUE = EXTRACTOR_MODS_ENABLE_DEFAULT_VALUE;

  public static final String EXTRACTOR_TSFILE_PARSER_KEY = "extractor.tsfile.parser";
  public static final String SOURCE_TSFILE_PARSER_KEY = "source.tsfile.parser";
  public static final String EXTRACTOR_TSFILE_PARSER_QUERY_VALUE = "query";
  public static final String EXTRACTOR_TSFILE_PARSER_SCAN_VALUE = "scan";

  // The memory that the parser of the source pre-allocates for the chunks of a chunk group, per
  // pipe. A wide table needs a batch of many columns, and a parser that starts from zero grows the
  // block column by column, so the amount can be reserved up front instead.
  public static final String EXTRACTOR_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY =
      "extractor.tsfile.parser.pre-allocated-memory";
  public static final String SOURCE_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY =
      "source.tsfile.parser.pre-allocated-memory";
  public static final long TSFILE_PARSER_PRE_ALLOCATED_MEMORY_DEFAULT_VALUE = 2L * 1024 * 1024;

  public static final String EXTRACTOR_REALTIME_ENABLE_KEY = "extractor.realtime.enable";
  public static final String SOURCE_REALTIME_ENABLE_KEY = "source.realtime.enable";
  public static final boolean EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE = true;
  public static final String EXTRACTOR_REALTIME_MODE_KEY = "extractor.realtime.mode";
  public static final String SOURCE_REALTIME_MODE_KEY = "source.realtime.mode";
  public static final String EXTRACTOR_REALTIME_MODE_HYBRID_VALUE = "hybrid";
  public static final String EXTRACTOR_REALTIME_MODE_FILE_VALUE = "file";
  public static final String EXTRACTOR_REALTIME_MODE_LOG_VALUE = "log";
  public static final String EXTRACTOR_REALTIME_MODE_FORCED_LOG_VALUE = "forced-log";
  public static final String EXTRACTOR_REALTIME_MODE_STREAM_MODE_VALUE = "stream";
  public static final String EXTRACTOR_REALTIME_MODE_BATCH_MODE_VALUE = "batch";
  public static final String EXTRACTOR_REALTIME_LOOSE_RANGE_KEY = "extractor.realtime.loose-range";
  public static final String SOURCE_REALTIME_LOOSE_RANGE_KEY = "source.realtime.loose-range";
  public static final String EXTRACTOR_REALTIME_LOOSE_RANGE_TIME_VALUE = "time";
  public static final String EXTRACTOR_REALTIME_LOOSE_RANGE_PATH_VALUE = "path";
  public static final String EXTRACTOR_REALTIME_LOOSE_RANGE_ALL_VALUE = "all";
  public static final String EXTRACTOR_REALTIME_LOOSE_RANGE_DEFAULT_VALUE = "";
  public static final String EXTRACTOR_REALTIME_REGION_LEVEL_DOWNGRADING_KEY =
      "extractor.realtime.region-level-downgrading";
  public static final String SOURCE_REALTIME_REGION_LEVEL_DOWNGRADING_KEY =
      "source.realtime.region-level-downgrading";
  public static final boolean EXTRACTOR_REALTIME_REGION_LEVEL_DOWNGRADING_DEFAULT_VALUE = false;

  public static final String EXTRACTOR_MODE_STREAMING_KEY = "extractor.mode.streaming";
  public static final String SOURCE_MODE_STREAMING_KEY = "source.mode.streaming";
  public static final boolean EXTRACTOR_MODE_STREAMING_DEFAULT_VALUE = true;
  public static final String EXTRACTOR_MODE_STRICT_KEY = "extractor.mode.strict";
  public static final String SOURCE_MODE_STRICT_KEY = "source.mode.strict";
  public static final boolean EXTRACTOR_MODE_STRICT_DEFAULT_VALUE = true;
  public static final String EXTRACTOR_MODE_SNAPSHOT_KEY = "extractor.mode.snapshot";
  public static final String SOURCE_MODE_SNAPSHOT_KEY = "source.mode.snapshot";
  public static final boolean EXTRACTOR_MODE_SNAPSHOT_DEFAULT_VALUE = false;
  public static final String EXTRACTOR_MODE_DOUBLE_LIVING_KEY = "extractor.mode.double-living";
  public static final String SOURCE_MODE_DOUBLE_LIVING_KEY = "source.mode.double-living";
  public static final String EXTRACTOR_DOUBLE_LIVING_KEY = "extractor.double-living";
  public static final String SOURCE_DOUBLE_LIVING_KEY = "source.double-living";
  public static final boolean EXTRACTOR_MODE_DOUBLE_LIVING_DEFAULT_VALUE = false;
  public static final List<String> DOUBLE_LIVING_KEYS =
      Collections.unmodifiableList(
          Arrays.asList(
              EXTRACTOR_MODE_DOUBLE_LIVING_KEY,
              SOURCE_MODE_DOUBLE_LIVING_KEY,
              EXTRACTOR_DOUBLE_LIVING_KEY,
              SOURCE_DOUBLE_LIVING_KEY));

  public static final String EXTRACTOR_START_TIME_KEY = "extractor.start-time";
  public static final String SOURCE_START_TIME_KEY = "source.start-time";
  public static final String EXTRACTOR_END_TIME_KEY = "extractor.end-time";
  public static final String SOURCE_END_TIME_KEY = "source.end-time";
  public static final String NOW_TIME_VALUE = "now";

  public static final String EXTRACTOR_LOOSE_RANGE_KEY = "extractor.loose-range";
  public static final String SOURCE_LOOSE_RANGE_KEY = "source.loose-range";

  public static final String _EXTRACTOR_WATERMARK_INTERVAL_KEY = "extractor.watermark-interval-ms";
  public static final String _SOURCE_WATERMARK_INTERVAL_KEY = "source.watermark-interval-ms";
  public static final long EXTRACTOR_WATERMARK_INTERVAL_DEFAULT_VALUE = -1; // -1 means no watermark
  public static final String EXTRACTOR_WATERMARK_INTERVAL_KEY = "extractor.watermark.interval-ms";
  public static final String SOURCE_WATERMARK_INTERVAL_KEY = "source.watermark.interval-ms";

  public static final String EXTRACTOR_IOTDB_USER_ID = "extractor.user-id";
  public static final String SOURCE_IOTDB_USER_ID = "source.user-id";

  public static final String EXTRACTOR_IOTDB_USER_KEY = "extractor.user";
  public static final String SOURCE_IOTDB_USER_KEY = "source.user";
  public static final String EXTRACTOR_IOTDB_USERNAME_KEY = "extractor.username";
  public static final String SOURCE_IOTDB_USERNAME_KEY = "source.username";

  public static final String EXTRACTOR_IOTDB_CLI_HOSTNAME = "extractor.cli-hostname";
  public static final String SOURCE_IOTDB_CLI_HOSTNAME = "source.cli-hostname";

  public static final String EXTRACTOR_IOTDB_PASSWORD_KEY = "extractor.password";
  public static final String SOURCE_IOTDB_PASSWORD_KEY = "source.password";

  public static final String EXTRACTOR_SKIP_IF_KEY = "extractor.skipif";
  public static final String SOURCE_SKIP_IF_KEY = "source.skipif";
  public static final String EXTRACTOR_IOTDB_SKIP_IF_NO_PRIVILEGES = "no-privileges";

  ////////////////// external sources ////////////////

  public static final String EXTERNAL_EXTRACTOR_BALANCE_STRATEGY_KEY = "extractor.balance-strategy";
  public static final String EXTERNAL_SOURCE_BALANCE_STRATEGY_KEY = "source.balance-strategy";
  public static final String EXTERNAL_EXTRACTOR_BALANCE_PROPORTION_STRATEGY = "proportion";
  public static final Set<String> EXTERNAL_EXTRACTOR_BALANCE_STRATEGY_SET =
      Collections.unmodifiableSet(
          new HashSet<>(Arrays.asList(EXTERNAL_EXTRACTOR_BALANCE_PROPORTION_STRATEGY)));

  public static final String EXTERNAL_EXTRACTOR_PARALLELISM_KEY = "extractor.parallelism";
  public static final String EXTERNAL_SOURCE_PARALLELISM_KEY = "source.parallelism";
  public static final int EXTERNAL_EXTRACTOR_PARALLELISM_DEFAULT_VALUE = 1;

  public static final String EXTERNAL_EXTRACTOR_SINGLE_INSTANCE_PER_NODE_KEY =
      "extractor.single-mode";
  public static final String EXTERNAL_SOURCE_SINGLE_INSTANCE_PER_NODE_KEY = "source.single-mode";
  public static final boolean EXTERNAL_EXTRACTOR_SINGLE_INSTANCE_PER_NODE_DEFAULT_VALUE = true;

  ///////////////////// pipe consensus /////////////////////

  public static final String EXTRACTOR_CONSENSUS_GROUP_ID_KEY = "extractor.consensus.group-id";
  public static final String EXTRACTOR_CONSENSUS_SENDER_DATANODE_ID_KEY =
      "extractor.consensus.sender-dn-id";
  public static final String EXTRACTOR_CONSENSUS_RECEIVER_DATANODE_ID_KEY =
      "extractor.consensus.receiver-dn-id";

  public static boolean isDoubleLiving(final PipeParameters sourceParameters) {
    for (final String key : DOUBLE_LIVING_KEYS) {
      final String value = getStringIgnoreCase(sourceParameters, key);
      if (value != null) {
        return Boolean.parseBoolean(value);
      }
    }
    return EXTRACTOR_MODE_DOUBLE_LIVING_DEFAULT_VALUE;
  }

  private static String getStringIgnoreCase(
      final PipeParameters parameters, final String expectedKey) {
    for (final Map.Entry<String, String> entry : parameters.getAttribute().entrySet()) {
      if (entry.getKey() != null
          && expectedKey.equalsIgnoreCase(entry.getKey().trim())
          && entry.getValue() != null
          && !entry.getValue().trim().isEmpty()) {
        return entry.getValue().trim();
      }
    }
    final String reducedKey =
        PipeParameters.KeyReducer.reduce(expectedKey.toLowerCase(Locale.ROOT));
    for (final Map.Entry<String, String> entry : parameters.getAttribute().entrySet()) {
      if (entry.getKey() != null
          && reducedKey.equalsIgnoreCase(entry.getKey().trim())
          && entry.getValue() != null
          && !entry.getValue().trim().isEmpty()) {
        return entry.getValue().trim();
      }
    }
    return null;
  }

  public static boolean isForwardingPipeRequestsEnabled(final PipeParameters parameters) {
    for (final String key : FORWARDING_PIPE_REQUESTS_KEYS) {
      final String value = getStringIgnoreCase(parameters, key);
      if (value != null) {
        return Boolean.parseBoolean(value);
      }
    }
    return false;
  }

  public static void removeDoubleLivingAttributes(final Map<String, String> sourceAttributes) {
    removeEquivalentAttributes(sourceAttributes, DOUBLE_LIVING_KEYS);
  }

  public static void disableForwardingPipeRequests(final Map<String, String> sourceAttributes) {
    removeEquivalentAttributes(sourceAttributes, FORWARDING_PIPE_REQUESTS_KEYS);
    sourceAttributes.put(SOURCE_FORWARDING_PIPE_REQUESTS_KEY, Boolean.FALSE.toString());
  }

  private static void removeEquivalentAttributes(
      final Map<String, String> sourceAttributes, final List<String> equivalentKeys) {
    final Set<String> reducedKeys =
        equivalentKeys.stream()
            .map(key -> PipeParameters.KeyReducer.reduce(key.toLowerCase(Locale.ROOT).trim()))
            .collect(Collectors.toSet());
    sourceAttributes
        .keySet()
        .removeIf(
            key ->
                key != null
                    && reducedKeys.contains(
                        PipeParameters.KeyReducer.reduce(key.toLowerCase(Locale.ROOT).trim())));
  }

  private PipeSourceConstant() {
    throw new IllegalStateException(PipeMessages.UTILITY_CLASS);
  }
}
