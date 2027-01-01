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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the specific
 * language governing permissions and limitations under the License.
 */

package org.apache.iotdb.commons.subscription.meta.topic;

import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBTreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.WithExclusionTreePattern;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Utilities for parsing tree patterns from subscription Topic attributes. */
public final class TopicTreePatternUtils {

  private static final String INCLUSION_PREFIX = "INCLUSION(";
  private static final String EXCLUSION_PREFIX = ", EXCLUSION(";

  private TopicTreePatternUtils() {
    // Utility class.
  }

  public static TreePattern parsePatternFromTopicConfig(final TopicConfig topicConfig) {
    final PipeParameters sourceParameters =
        new PipeParameters(new HashMap<>(topicConfig.getAttributesWithSourcePathOrPattern()))
            .addOrReplaceEquivalentAttributes(
                new PipeParameters(topicConfig.getAttributesWithSourcePrefix()));
    return parsePatternFromSourceParameters(sourceParameters);
  }

  public static TreePattern parsePatternFromSourceParameters(
      final PipeParameters sourceParameters) {
    final Map<String, String> attributes = new HashMap<>(sourceParameters.getAttribute());
    final InclusionExclusionPatterns prefixPattern = extractTopicPattern(attributes);
    normalizeTopicInclusionExclusion(attributes);
    if (prefixPattern != null) {
      return buildPatternWithPrefixInclusionExclusion(
          attributes,
          prefixPattern,
          TreePattern.isTreeModelDataAllowToBeCaptured(sourceParameters));
    }
    return TreePattern.parsePipePatternFromSourceParameters(new PipeParameters(attributes));
  }

  private static InclusionExclusionPatterns extractTopicPattern(
      final Map<String, String> sourceAttributes) {
    for (final Map.Entry<String, String> entry : new HashMap<>(sourceAttributes).entrySet()) {
      if (entry.getKey() == null || !"pattern".equals(reduceAttributeKey(entry.getKey()))) {
        continue;
      }
      final InclusionExclusionPatterns patterns =
          parseTopicPathInclusionExclusion(entry.getValue());
      if (patterns != null) {
        sourceAttributes.remove(entry.getKey());
        return patterns;
      }
    }
    return null;
  }

  private static TreePattern buildPatternWithPrefixInclusionExclusion(
      final Map<String, String> sourceAttributes,
      final InclusionExclusionPatterns prefixPattern,
      final boolean isTreeModelDataAllowedToBeCaptured) {
    final List<TreePattern> inclusionPatterns = new ArrayList<>();
    inclusionPatterns.add(
        TreePattern.parsePatternFromString(
            prefixPattern.inclusion(),
            isTreeModelDataAllowedToBeCaptured,
            pattern -> new PrefixTreePattern(isTreeModelDataAllowedToBeCaptured, pattern)));

    final List<TreePattern> exclusionPatterns = new ArrayList<>();
    exclusionPatterns.add(
        TreePattern.parsePatternFromString(
            prefixPattern.exclusion(),
            isTreeModelDataAllowedToBeCaptured,
            pattern -> new PrefixTreePattern(isTreeModelDataAllowedToBeCaptured, pattern)));

    final Map<String, String> inclusionAttributes = new HashMap<>(sourceAttributes);
    for (final String key : new ArrayList<>(sourceAttributes.keySet())) {
      final String reducedKey = reduceAttributeKey(key);
      final boolean isPrefixExclusion = "pattern.exclusion".equals(reducedKey);
      if (isPrefixExclusion || "path.exclusion".equals(reducedKey)) {
        final String value = sourceAttributes.get(key);
        if (value != null && !value.trim().isEmpty()) {
          exclusionPatterns.add(
              TreePattern.parsePatternFromString(
                  value,
                  isTreeModelDataAllowedToBeCaptured,
                  pattern ->
                      isPrefixExclusion
                          ? new PrefixTreePattern(isTreeModelDataAllowedToBeCaptured, pattern)
                          : new IoTDBTreePattern(isTreeModelDataAllowedToBeCaptured, pattern)));
        }
        inclusionAttributes.remove(key);
      }
    }

    if (hasInclusionAttributes(inclusionAttributes)) {
      inclusionPatterns.add(
          TreePattern.parsePipePatternFromSourceParameters(
              new PipeParameters(inclusionAttributes)));
    }

    final TreePattern inclusionPattern =
        TreePattern.buildUnionPattern(isTreeModelDataAllowedToBeCaptured, inclusionPatterns);
    final TreePattern exclusionPattern =
        TreePattern.buildUnionPattern(isTreeModelDataAllowedToBeCaptured, exclusionPatterns);
    return new WithExclusionTreePattern(
        isTreeModelDataAllowedToBeCaptured, inclusionPattern, exclusionPattern);
  }

  private static boolean hasInclusionAttributes(final Map<String, String> attributes) {
    for (final Map.Entry<String, String> entry : attributes.entrySet()) {
      final String reducedKey = reduceAttributeKey(entry.getKey());
      if (("path".equals(reducedKey)
              || "path.inclusion".equals(reducedKey)
              || "pattern".equals(reducedKey)
              || "pattern.inclusion".equals(reducedKey))
          && entry.getValue() != null) {
        return true;
      }
    }
    return false;
  }

  static void normalizeTopicInclusionExclusion(final Map<String, String> sourceAttributes) {
    for (final Map.Entry<String, String> entry : new HashMap<>(sourceAttributes).entrySet()) {
      if (entry.getKey() == null) {
        continue;
      }
      final String reducedKey = reduceAttributeKey(entry.getKey());
      if (!"path".equals(reducedKey) && !"pattern".equals(reducedKey)) {
        continue;
      }

      final InclusionExclusionPatterns patterns =
          parseTopicPathInclusionExclusion(entry.getValue());
      if (patterns == null) {
        continue;
      }

      sourceAttributes.remove(entry.getKey());
      appendEquivalentPatterns(
          sourceAttributes, "source." + reducedKey + ".inclusion", patterns.inclusion());
      appendEquivalentPatterns(
          sourceAttributes, "source." + reducedKey + ".exclusion", patterns.exclusion());
      if ("pattern".equals(reducedKey)) {
        replaceEquivalentAttribute(sourceAttributes, "source.pattern.format", "prefix");
      }
    }
  }

  private static InclusionExclusionPatterns parseTopicPathInclusionExclusion(
      final String topicPath) {
    if (topicPath == null) {
      return null;
    }

    final String path = topicPath.trim();
    if (!path.startsWith(INCLUSION_PREFIX)) {
      return null;
    }

    final int inclusionEnd = findMatchingParenthesis(path, INCLUSION_PREFIX.length() - 1);
    if (inclusionEnd < 0) {
      return null;
    }

    final String remaining = path.substring(inclusionEnd + 1).trim();
    if (!remaining.startsWith(EXCLUSION_PREFIX)) {
      return null;
    }
    final int exclusionPrefixStart = path.indexOf(EXCLUSION_PREFIX, inclusionEnd + 1);
    final int exclusionOpen = exclusionPrefixStart + EXCLUSION_PREFIX.length() - 1;
    final int exclusionEnd = findMatchingParenthesis(path, exclusionOpen);
    if (exclusionEnd != path.length() - 1) {
      return null;
    }

    final String inclusion = path.substring(INCLUSION_PREFIX.length(), inclusionEnd).trim();
    final String exclusion = path.substring(exclusionOpen + 1, exclusionEnd).trim();
    return inclusion.isEmpty() || exclusion.isEmpty()
        ? null
        : new InclusionExclusionPatterns(inclusion, exclusion);
  }

  private static int findMatchingParenthesis(final String text, final int openParenIndex) {
    int depth = 1;
    boolean inBackticks = false;
    for (int index = openParenIndex + 1; index < text.length(); index++) {
      final char current = text.charAt(index);
      if (current == '`') {
        if (inBackticks && index + 1 < text.length() && text.charAt(index + 1) == '`') {
          index++;
        } else {
          inBackticks = !inBackticks;
        }
      } else if (!inBackticks && current == '(') {
        depth++;
      } else if (!inBackticks && current == ')') {
        depth--;
        if (depth == 0) {
          return index;
        }
      }
    }
    return -1;
  }

  private static void appendEquivalentPatterns(
      final Map<String, String> attributes, final String key, final String patterns) {
    final String reducedKey = reduceAttributeKey(key);
    final List<String> mergedPatterns = new ArrayList<>();
    for (final String existingKey : new ArrayList<>(attributes.keySet())) {
      if (Objects.equals(reducedKey, reduceAttributeKey(existingKey))) {
        final String existingPatterns = attributes.remove(existingKey);
        if (existingPatterns != null && !existingPatterns.trim().isEmpty()) {
          mergedPatterns.add(existingPatterns);
        }
      }
    }
    mergedPatterns.add(patterns);
    attributes.put(key, String.join(",", mergedPatterns));
  }

  private static void replaceEquivalentAttribute(
      final Map<String, String> attributes, final String key, final String value) {
    final String reducedKey = reduceAttributeKey(key);
    attributes
        .keySet()
        .removeIf(existingKey -> Objects.equals(reducedKey, reduceAttributeKey(existingKey)));
    attributes.put(key, value);
  }

  private static String reduceAttributeKey(final String key) {
    return key == null
        ? null
        : PipeParameters.KeyReducer.reduce(key.trim().toLowerCase(Locale.ROOT));
  }

  private record InclusionExclusionPatterns(String inclusion, String exclusion) {}
}
