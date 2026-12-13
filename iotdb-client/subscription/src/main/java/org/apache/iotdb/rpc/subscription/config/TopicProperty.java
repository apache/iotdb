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

  static {
    final Map<String, TopicProperty> properties = new HashMap<>();
    for (final TopicProperty property : values()) {
      properties.put(property.key, property);
    }
    PROPERTIES_BY_KEY = Collections.unmodifiableMap(properties);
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
    if (attributes == null) {
      return normalizedAttributes;
    }
    attributes.forEach(
        (key, value) -> {
          final TopicProperty property = fromKey(key);
          if (property == null) {
            normalizedAttributes.put(key, value);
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
      if (property != null && !normalizedKeys.add(property.key)) {
        return property.key;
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
