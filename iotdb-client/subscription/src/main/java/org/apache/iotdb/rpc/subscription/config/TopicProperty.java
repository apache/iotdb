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

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Built-in topic keys and the properties that affect a batch's filtering configuration. */
public enum TopicProperty {
  PATH(TopicConstant.PATH_KEY, true),
  PATTERN(TopicConstant.PATTERN_KEY, true),
  DATABASE(TopicConstant.DATABASE_KEY, true),
  TABLE(TopicConstant.TABLE_KEY, true),
  COLUMN_FILTER(TopicConstant.COLUMN_FILTER_KEY, true),
  TAG_FILTER(TopicConstant.TAG_FILTER_KEY, true),
  START_TIME(TopicConstant.START_TIME_KEY, true),
  END_TIME(TopicConstant.END_TIME_KEY, true),
  LOOSE_RANGE(TopicConstant.LOOSE_RANGE_KEY, true),
  STRICT(TopicConstant.STRICT_KEY, true),
  SQL_DIALECT("__system.sql-dialect", true),
  SOURCE_CAPTURE_TREE("source.capture.tree", true),
  EXTRACTOR_CAPTURE_TREE("extractor.capture.tree", true),
  RETENTION_BYTES(TopicConstant.RETENTION_BYTES_KEY, false),
  RETENTION_MS(TopicConstant.RETENTION_MS_KEY, false),
  RETAIN_PROGRESS_AFTER_UNSUBSCRIBE(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, false),
  MODE(TopicConstant.MODE_KEY, false),
  REALTIME_MODE(TopicConstant.REALTIME_MODE_KEY, false),
  ORDER_MODE(TopicConstant.ORDER_MODE_KEY, false),
  FORMAT(TopicConstant.FORMAT_KEY, false),
  RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS(
      TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY, false),
  OWNER_ID(TopicConstant.OWNER_ID_KEY, false),
  OWNER_EPOCH(TopicConstant.OWNER_EPOCH_KEY, false),
  MAX_OWNER_EPOCH(TopicConstant.MAX_OWNER_EPOCH_KEY, false),
  OWNER_LEASE_DURATION_MS(TopicConstant.OWNER_LEASE_DURATION_MS_KEY, false);

  private static final Map<String, TopicProperty> PROPERTIES_BY_KEY;
  private static final Map<String, String> PIPE_ATTRIBUTE_PREFIX_TO_STAGE;

  static {
    final Map<String, TopicProperty> properties = new HashMap<>();
    for (final TopicProperty property : values()) {
      properties.put(property.key, property);
    }
    PROPERTIES_BY_KEY = Collections.unmodifiableMap(properties);

    final Map<String, String> pipeAttributePrefixToStage = new HashMap<>();
    pipeAttributePrefixToStage.put("extractor.", "source.");
    pipeAttributePrefixToStage.put("source.", "source.");
    pipeAttributePrefixToStage.put("processor.", "processor.");
    pipeAttributePrefixToStage.put("connector.", "sink.");
    pipeAttributePrefixToStage.put("sink.", "sink.");
    pipeAttributePrefixToStage.put("extractor", "source");
    pipeAttributePrefixToStage.put("source", "source");
    pipeAttributePrefixToStage.put("processor", "processor");
    pipeAttributePrefixToStage.put("connector", "sink");
    pipeAttributePrefixToStage.put("sink", "sink");
    PIPE_ATTRIBUTE_PREFIX_TO_STAGE = Collections.unmodifiableMap(pipeAttributePrefixToStage);
  }

  private final String key;
  private final boolean filteringProperty;

  TopicProperty(final String key, final boolean filteringProperty) {
    this.key = key;
    this.filteringProperty = filteringProperty;
  }

  public String getKey() {
    return key;
  }

  public boolean isFilteringProperty() {
    return filteringProperty;
  }

  public static TopicProperty fromKey(final String key) {
    return key == null ? null : PROPERTIES_BY_KEY.get(key.trim().toLowerCase(Locale.ROOT));
  }

  public static Map<String, String> normalizeAttributes(final Map<String, String> attributes) {
    final Map<String, String> normalizedAttributes = new HashMap<>();
    if (attributes == null) {
      return normalizedAttributes;
    }
    attributes.forEach(
        (key, value) -> {
          final TopicProperty property = fromKey(key);
          normalizedAttributes.put(
              property == null ? key : property.key, property == null ? value : trim(value));
        });
    return normalizedAttributes;
  }

  public static void replaceNowTimeValues(
      final Map<String, String> attributes, final String currentTime) {
    attributes.replaceAll(
        (key, value) -> {
          final TopicProperty property = fromKey(key);
          return value != null
                  && TopicConstant.NOW_TIME_VALUE.equalsIgnoreCase(value.trim())
                  && (property == START_TIME || property == END_TIME)
              ? currentTime
              : value;
        });
  }

  public static boolean containsAttribute(
      final Map<String, String> attributes, final String expectedKey) {
    return attributes.keySet().stream()
        .filter(key -> key != null)
        .anyMatch(key -> expectedKey.equalsIgnoreCase(key.trim()));
  }

  public static String getAttributeValue(
      final Map<String, String> attributes, final String expectedKey, final String defaultValue) {
    return attributes.entrySet().stream()
        .filter(entry -> entry.getKey() != null)
        .filter(entry -> expectedKey.equalsIgnoreCase(entry.getKey().trim()))
        .map(Map.Entry::getValue)
        .filter(value -> value != null)
        .map(String::trim)
        .findFirst()
        .orElse(defaultValue);
  }

  public static String getDuplicatePipeAttributeKey(final Map<String, String> attributes) {
    if (attributes == null) {
      return null;
    }
    final Set<String> normalizedKeys = new HashSet<>();
    for (final String key : attributes.keySet()) {
      final TopicProperty property = fromKey(key);
      if (property != null
          && property != SOURCE_CAPTURE_TREE
          && property != EXTRACTOR_CAPTURE_TREE) {
        continue;
      }
      final String pipeAttributeIdentity = getPipeAttributeIdentity(key);
      if (pipeAttributeIdentity != null && !normalizedKeys.add(pipeAttributeIdentity)) {
        return pipeAttributeIdentity;
      }
    }
    return null;
  }

  public static Map<String, String> normalizePipeAttributesForDeserialization(
      final Map<String, String> attributes) {
    final Map<String, String> normalizedAttributes = new HashMap<>();
    final Map<String, String> selectedKeys = new HashMap<>();
    if (attributes == null) {
      return normalizedAttributes;
    }
    attributes.forEach(
        (key, value) -> {
          final TopicProperty property = fromKey(key);
          if (property != null
              && property != SOURCE_CAPTURE_TREE
              && property != EXTRACTOR_CAPTURE_TREE) {
            normalizedAttributes.put(key, value);
            return;
          }

          final String pipeAttributeIdentity = getPipeAttributeIdentity(key);
          if (pipeAttributeIdentity == null) {
            normalizedAttributes.put(key, value);
            return;
          }

          final String selectedKey = selectedKeys.get(pipeAttributeIdentity);
          final int keyRank = getPipeAttributeKeyRank(key, pipeAttributeIdentity);
          final int selectedKeyRank = getPipeAttributeKeyRank(selectedKey, pipeAttributeIdentity);
          if (selectedKey == null
              || keyRank > selectedKeyRank
              || (keyRank == selectedKeyRank && key.compareTo(selectedKey) < 0)) {
            selectedKeys.put(pipeAttributeIdentity, key);
            if (selectedKey != null) {
              normalizedAttributes.remove(selectedKey);
            }
            normalizedAttributes.put(key, value);
          }
        });
    return normalizedAttributes;
  }

  public static String getPipeAttributeIdentity(final String key) {
    if (key == null) {
      return null;
    }

    final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
    for (final Map.Entry<String, String> entry : PIPE_ATTRIBUTE_PREFIX_TO_STAGE.entrySet()) {
      final String prefix = entry.getKey();
      final String stage = entry.getValue();
      if (normalizedKey.equals(prefix)) {
        return stage;
      }
      if (prefix.endsWith(".") && normalizedKey.startsWith(prefix)) {
        final String identity = stage + normalizedKey.substring(prefix.length());
        if ("source.database-name".equals(identity)) {
          return "source.database";
        }
        if ("source.table-name".equals(identity)) {
          return "source.table";
        }
        return identity;
      }
    }
    return null;
  }

  private static int getPipeAttributeKeyRank(final String key, final String identity) {
    if (key == null) {
      return 0;
    }
    final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
    // Match VisibilityUtils: an explicit extractor.capture.tree takes precedence over the
    // source.capture.tree default injected when creating a tree view.
    if (EXTRACTOR_CAPTURE_TREE.getKey().equals(normalizedKey)) {
      return key.equals(normalizedKey) ? 5 : 4;
    }
    if (key.equals(identity)) {
      return 3;
    }
    if (normalizedKey.equals(identity)) {
      return 2;
    }
    final String aliasPrefix;
    if (identity.equals("source") || identity.startsWith("source.")) {
      aliasPrefix = "extractor";
    } else if (identity.equals("sink") || identity.startsWith("sink.")) {
      aliasPrefix = "connector";
    } else {
      return 0;
    }
    final String stagePrefix = aliasPrefix.equals("extractor") ? "source" : "sink";
    final String aliasIdentity = aliasPrefix + identity.substring(stagePrefix.length());
    return normalizedKey.equals(aliasIdentity) ? 1 : 0;
  }

  public static String canonicalizeKey(final String key) {
    final TopicProperty property = fromKey(key);
    return property == null ? key : property.getKey();
  }

  private static String trim(final String value) {
    return value == null ? null : value.trim();
  }
}
