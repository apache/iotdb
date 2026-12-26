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

package org.apache.iotdb.commons.utils;

import org.apache.iotdb.commons.i18n.UtilMessages;

import org.apache.tsfile.common.conf.TSFileDescriptor;

import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Utility methods for evaluating Java regular expressions with a bounded character-access budget
 * governed by {@code pattern_matching_threshold}.
 */
public final class RegexUtils {

  // TsFile's built-in MatcherInput throws this English message regardless of IoTDB build locale.
  private static final String TSFILE_PATTERN_ACCESS_THRESHOLD_EXCEEDED =
      "Pattern access threshold exceeded";

  private RegexUtils() {
    // Utility class
  }

  public static CharSequence boundedInput(final CharSequence input) {
    return boundedInput(
        input, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());
  }

  public static CharSequence boundedInput(final CharSequence input, final int accessThreshold) {
    Objects.requireNonNull(input);
    return new BoundedCharSequence(input, new AccessCounter(accessThreshold));
  }

  /**
   * Creates a {@link Matcher} whose input is wrapped in a bounded {@link CharSequence} limited by
   * {@code pattern_matching_threshold}.
   *
   * <p>Callers must <b>not</b> call {@link Matcher#reset(CharSequence)} with a raw {@link
   * CharSequence} on the returned matcher, as {@code reset(CharSequence)} replaces the underlying
   * text and would bypass the character-access limit. Create a new matcher via {@link
   * #matcher(Pattern, CharSequence)} or pass {@link #boundedInput(CharSequence)} instead.
   */
  public static Matcher matcher(final Pattern pattern, final CharSequence input) {
    return pattern.matcher(boundedInput(input));
  }

  /**
   * Creates a {@link Matcher} whose input is wrapped in a bounded {@link CharSequence} limited by
   * {@code accessThreshold}.
   *
   * <p>Callers must <b>not</b> call {@link Matcher#reset(CharSequence)} with a raw {@link
   * CharSequence} on the returned matcher; create a new matcher via {@link #matcher(Pattern,
   * CharSequence, int)} or pass {@link #boundedInput(CharSequence, int)} instead.
   */
  public static Matcher matcher(
      final Pattern pattern, final CharSequence input, final int accessThreshold) {
    return pattern.matcher(boundedInput(input, accessThreshold));
  }

  public static boolean isPatternAccessThresholdExceeded(final Throwable throwable) {
    if (!(throwable instanceof IllegalStateException)) {
      return false;
    }
    final String message = throwable.getMessage();
    return UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728.equals(message)
        || TSFILE_PATTERN_ACCESS_THRESHOLD_EXCEEDED.equals(message);
  }

  public static boolean matches(final Pattern pattern, final CharSequence input) {
    return matcher(pattern, input).matches();
  }

  public static boolean matches(final String regex, final CharSequence input) {
    return matches(Pattern.compile(regex), input);
  }

  public static boolean find(final Pattern pattern, final CharSequence input) {
    return matcher(pattern, input).find();
  }

  public static String[] split(final Pattern pattern, final CharSequence input) {
    return pattern.split(boundedInput(input));
  }

  private static final class AccessCounter {

    private long count;
    private final int accessThreshold;

    private AccessCounter(final int accessThreshold) {
      this.accessThreshold = accessThreshold;
    }

    private void check() {
      if (++count > accessThreshold) {
        throw new IllegalStateException(
            UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728);
      }
    }
  }

  private static final class BoundedCharSequence implements CharSequence {

    private final CharSequence value;
    private final AccessCounter accessCounter;

    private BoundedCharSequence(final CharSequence value, final AccessCounter accessCounter) {
      this.value = value;
      this.accessCounter = accessCounter;
    }

    @Override
    public int length() {
      return value.length();
    }

    @Override
    public char charAt(final int index) {
      accessCounter.check();
      return value.charAt(index);
    }

    @Override
    public CharSequence subSequence(final int start, final int end) {
      return new BoundedCharSequence(value.subSequence(start, end), accessCounter);
    }

    @Override
    public String toString() {
      return value.toString();
    }
  }
}
