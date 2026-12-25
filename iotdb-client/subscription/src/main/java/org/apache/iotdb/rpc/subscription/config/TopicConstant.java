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

import org.apache.iotdb.rpc.subscription.i18n.SubscriptionMessages;

public class TopicConstant {

  /** Reserved prefix for topics created by StreamNode. */
  public static final String STREAM_NODE_TOPIC_NAME_PREFIX = "__stream__";

  public static final String PATH_KEY = "path";
  public static final String PATH_DEFAULT_VALUE = "root.**";
  public static final String PATTERN_KEY = "pattern";
  public static final String PATTERN_DEFAULT_VALUE = "root";

  public static final String DATABASE_KEY = "database";
  public static final String TABLE_KEY = "table";
  public static final String COLUMN_FILTER_KEY = "column-filter";
  public static final String TAG_FILTER_KEY = "tag-filter";
  public static final String RETENTION_BYTES_KEY = "retention.bytes";
  public static final String RETENTION_MS_KEY = "retention.ms";
  public static final String RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY =
      "retain.progress.after.unsubscribe";
  public static final String RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_DEFAULT_VALUE = "false";
  public static final String DATABASE_DEFAULT_VALUE = ".*";
  public static final String TABLE_DEFAULT_VALUE = ".*";
  public static final String COLUMN_FILTER_DEFAULT_VALUE = "true";
  public static final String TAG_FILTER_DEFAULT_VALUE = "true";

  public static final String START_TIME_KEY = "start-time";
  public static final String END_TIME_KEY = "end-time";
  public static final String NOW_TIME_VALUE = "now";

  public static final String MODE_KEY = "mode";
  public static final String MODE_INITIAL_VALUE = "initial";
  public static final String MODE_SNAPSHOT_VALUE = "snapshot";
  public static final String MODE_INCREMENTAL_VALUE = "incremental";
  public static final String MODE_DEFAULT_VALUE = MODE_INITIAL_VALUE;

  public static final String REALTIME_MODE_KEY = "realtime.mode";
  public static final String REALTIME_MODE_STREAM_VALUE = "stream";
  public static final String REALTIME_MODE_BATCH_VALUE = "batch";
  public static final String REALTIME_MODE_DEFAULT_VALUE = REALTIME_MODE_STREAM_VALUE;
  public static final String EXTRACTOR_REALTIME_MODE_KEY = "extractor.realtime.mode";
  public static final String SOURCE_REALTIME_MODE_KEY = "source.realtime.mode";

  static final String LEGACY_MODE_LIVE_VALUE = "live";
  static final String LEGACY_MODE_CONSENSUS_VALUE = "consensus";

  /**
   * @deprecated Use {@link #MODE_INITIAL_VALUE}.
   */
  @Deprecated public static final String MODE_LIVE_VALUE = LEGACY_MODE_LIVE_VALUE;

  /**
   * @deprecated Use {@link #MODE_INCREMENTAL_VALUE}.
   */
  @Deprecated public static final String MODE_CONSENSUS_VALUE = LEGACY_MODE_CONSENSUS_VALUE;

  public static final String ORDER_MODE_KEY = "order-mode";
  public static final String ORDER_MODE_LEADER_ONLY_VALUE = "leader-only";
  public static final String ORDER_MODE_MULTI_WRITER_VALUE = "multi-writer";
  public static final String ORDER_MODE_PER_WRITER_VALUE = "per-writer";
  public static final String ORDER_MODE_DEFAULT_VALUE = ORDER_MODE_LEADER_ONLY_VALUE;

  public static final String FORMAT_KEY = "format";
  public static final String FORMAT_RECORD_HANDLER_VALUE = "SubscriptionRecordHandler";
  public static final String FORMAT_TS_FILE_VALUE = "SubscriptionTsFileHandler";
  public static final String FORMAT_DEFAULT_VALUE = FORMAT_RECORD_HANDLER_VALUE;

  @Deprecated
  public static final String FORMAT_SESSION_DATA_SETS_HANDLER_VALUE = FORMAT_RECORD_HANDLER_VALUE;

  @Deprecated public static final String FORMAT_TS_FILE_HANDLER_VALUE = FORMAT_TS_FILE_VALUE;

  public static final String LOOSE_RANGE_KEY = "loose-range";
  public static final String LOOSE_RANGE_TIME_VALUE = "time";
  public static final String LOOSE_RANGE_PATH_VALUE = "path";
  public static final String LOOSE_RANGE_ALL_VALUE = "all";
  public static final String LOOSE_RANGE_DEFAULT_VALUE = "";

  public static final String STRICT_KEY = "strict";
  public static final String STRICT_DEFAULT_VALUE = "true";

  // Overrides subscription_recycle_uncommitted_event_interval_ms for this topic.
  public static final String RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY =
      "recycle-uncommitted-event-interval-ms";

  public static final String OWNER_ID_KEY = "owner-id";
  public static final String OWNER_EPOCH_KEY = "owner-epoch";
  // Highest owner epoch ever granted for this topic. Retained across clearOwner so that owner
  // epoch is globally monotonic and never reused, even after a clear -> re-enable cycle. Stored as
  // a topic attribute so it survives serialization automatically (self-describing).
  public static final String MAX_OWNER_EPOCH_KEY = "max-owner-epoch";
  public static final String OWNER_LEASE_DURATION_MS_KEY = "owner-lease-duration-ms";

  public static boolean isStreamNodeTopicName(final String topicName) {
    return topicName != null && topicName.startsWith(STREAM_NODE_TOPIC_NAME_PREFIX);
  }

  private TopicConstant() {
    throw new IllegalStateException(SubscriptionMessages.UTILITY_CLASS);
  }
}
