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

public enum TopicProperty {
  PATH(TopicConstant.PATH_KEY),
  PATTERN(TopicConstant.PATTERN_KEY),
  START_TIME(TopicConstant.START_TIME_KEY),
  END_TIME(TopicConstant.END_TIME_KEY),
  LOOSE_RANGE(TopicConstant.LOOSE_RANGE_KEY),
  MODE(TopicConstant.MODE_KEY),
  FORMAT(TopicConstant.FORMAT_KEY);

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

  TopicProperty(final String key) {
    this.key = key;
  }

  public String getKey() {
    return key;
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

  public static Map<String, String> normalizeAttributesForDeserialization(
      final Map<String, String> attributes) {
    final Map<String, String> normalizedAttributes = new HashMap<>();
    final Map<String, String> selectedSourceKeys = new HashMap<>();
    final Map<String, String> selectedPipeAttributeKeys = new HashMap<>();
    if (attributes == null) {
      return normalizedAttributes;
    }
    attributes.forEach(
        (key, value) -> {
          final TopicProperty property = fromKey(key);
          if (property == null) {
            final String pipeAttributeIdentity = getPipeAttributeIdentity(key);
            if (pipeAttributeIdentity == null) {
              normalizedAttributes.put(key, value);
              return;
            }

            final String selectedPipeAttributeKey =
                selectedPipeAttributeKeys.get(pipeAttributeIdentity);
            final int pipeAttributeKeyRank = getPipeAttributeKeyRank(key, pipeAttributeIdentity);
            final int selectedPipeAttributeKeyRank =
                getPipeAttributeKeyRank(selectedPipeAttributeKey, pipeAttributeIdentity);
            if (selectedPipeAttributeKey == null
                || pipeAttributeKeyRank > selectedPipeAttributeKeyRank
                || (pipeAttributeKeyRank == selectedPipeAttributeKeyRank
                    && key.compareTo(selectedPipeAttributeKey) < 0)) {
              selectedPipeAttributeKeys.put(pipeAttributeIdentity, key);
              if (selectedPipeAttributeKey != null) {
                normalizedAttributes.remove(selectedPipeAttributeKey);
              }
              normalizedAttributes.put(key, value);
            }
            return;
          }

          final String selectedSourceKey = selectedSourceKeys.get(property.key);
          final boolean isCanonicalKey = property.key.equals(key);
          final boolean hasSelectedCanonicalKey = property.key.equals(selectedSourceKey);
          if (selectedSourceKey == null
              || isCanonicalKey
              || (!hasSelectedCanonicalKey && key.compareTo(selectedSourceKey) < 0)) {
            selectedSourceKeys.put(property.key, key);
            normalizedAttributes.put(property.key, trim(value));
          }
        });
    return normalizedAttributes;
  }

  private static String getPipeAttributeIdentity(final String key) {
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
        return stage + normalizedKey.substring(prefix.length());
      }
    }
    return null;
  }

  private static int getPipeAttributeKeyRank(final String key, final String identity) {
    if (key == null) {
      return 0;
    }
    if (key.equals(identity)) {
      return 3;
    }
    final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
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
    if (normalizedKey.equals(aliasIdentity)) {
      return 1;
    }
    return 0;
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

  public static String getDuplicateAttributeKey(final Map<String, String> attributes) {
    if (attributes == null) {
      return null;
    }
    final Set<String> normalizedKeys = new HashSet<>();
    for (final String key : attributes.keySet()) {
      final TopicProperty property = fromKey(key);
      if (property != null) {
        if (!normalizedKeys.add(property.key)) {
          return property.key;
        }
        continue;
      }
      final String pipeAttributeIdentity = getPipeAttributeIdentity(key);
      if (pipeAttributeIdentity != null && !normalizedKeys.add(pipeAttributeIdentity)) {
        return pipeAttributeIdentity;
      }
    }
    return null;
  }

  public static String canonicalizeKey(final String key) {
    final TopicProperty property = fromKey(key);
    return property == null ? key : property.key;
  }

  private static String trim(final String value) {
    return value == null ? null : value.trim();
  }
}
