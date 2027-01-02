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

package org.apache.iotdb.library.string;

import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.UDTF;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameterValidator;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.customizer.strategy.MappableRowByRowAccessStrategy;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.eclipse.collections.impl.list.mutable.primitive.IntArrayList;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** This function replaces substring according to regex parameter from an input series. */
public class UDTFRegexReplace implements UDTF {

  private Pattern pattern;
  private String replace;
  private boolean hasReplacementMeta;
  private int limit;
  private int offset;
  private boolean reverse;

  @Override
  public void validate(UDFParameterValidator validator) throws Exception {
    validator
        .validateInputSeriesNumber(1)
        .validateInputSeriesDataType(0, Type.TEXT)
        .validateRequiredAttribute("regex")
        .validateRequiredAttribute("replace")
        .validate(
            regex -> ((String) regex).length() > 0 && isValidRegex((String) regex),
            LibraryUdfMessages
                .EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AND_HAS_TO_BE_A_VALID_REGULAR_EXPRESSION_751072ED,
            validator.getParameters().getString("regex"))
        .validate(
            limit -> (int) limit >= -1,
            LibraryUdfMessages
                .EXCEPTION_LIMIT_HAS_TO_BE_1_FOR_REPLACING_ALL_MATCHES_OR_NON_NEGATIVE_INTEGERS_FOR_LIMITED_TIMES_30768594,
            validator.getParameters().getIntOrDefault("limit", -1))
        .validate(
            offset -> (int) offset >= 0,
            LibraryUdfMessages
                .EXCEPTION_OFFSET_HAS_TO_BE_NON_NEGATIVE_TO_SKIP_FIRST_SEVERAL_MATCHES_2284C622,
            validator.getParameters().getIntOrDefault("offset", 0));
  }

  private static boolean isValidRegex(String regex) {
    try {
      Pattern.compile(regex);
      return true;
    } catch (PatternSyntaxException e) {
      return false;
    }
  }

  @Override
  public void beforeStart(UDFParameters udfParameters, UDTFConfigurations udtfConfigurations)
      throws Exception {
    pattern = Pattern.compile(udfParameters.getString("regex"));
    replace = udfParameters.getString("replace");
    hasReplacementMeta = replace.indexOf('$') >= 0 || replace.indexOf('\\') >= 0;
    limit = udfParameters.getIntOrDefault("limit", -1);
    offset = udfParameters.getIntOrDefault("offset", 0);
    reverse = udfParameters.getBooleanOrDefault("reverse", false);
    udtfConfigurations
        .setAccessStrategy(new MappableRowByRowAccessStrategy())
        .setOutputDataType(Type.TEXT);
  }

  @Override
  public void transform(Row row, PointCollector collector) throws Exception {
    if (row.isNull(0)) {
      return;
    }
    String origin = row.getString(0);
    Matcher matcher = RegexUtils.matcher(pattern, origin);
    String result = getResult(origin, matcher);
    collector.putString(row.getTime(), result);
  }

  @Override
  public Object transform(Row row) throws IOException {
    if (row.isNull(0)) {
      return null;
    }
    String origin = row.getString(0);
    Matcher matcher = RegexUtils.matcher(pattern, origin);

    return getResult(origin, matcher);
  }

  @Override
  public void transform(Column[] columns, ColumnBuilder builder) throws Exception {
    Binary[] inputs = columns[0].getBinaries();
    boolean[] isNulls = columns[0].isNull();

    int count = columns[0].getPositionCount();
    for (int i = 0; i < count; i++) {
      if (isNulls[i]) {
        builder.appendNull();
      } else {
        String origin = inputs[i].toString();
        Matcher matcher = RegexUtils.matcher(pattern, origin);
        builder.writeBinary(new Binary(getResult(origin, matcher).getBytes()));
      }
    }
  }

  /** Apply the same replacement and capture rules to a scalar expression in the table model. */
  public static String replace(
      String origin, Pattern pattern, String replacement, int limit, int offset, boolean reverse) {
    UDTFRegexReplace operation = new UDTFRegexReplace();
    operation.replace = replacement;
    operation.hasReplacementMeta = replacement.indexOf('$') >= 0 || replacement.indexOf('\\') >= 0;
    operation.limit = limit;
    operation.offset = offset;
    operation.reverse = reverse;
    return operation.getResult(origin, RegexUtils.matcher(pattern, origin));
  }

  private String getResult(String origin, Matcher matcher) {
    if (limit == 0) {
      return origin;
    }
    return reverse ? replaceReverse(origin, matcher) : replaceForward(origin, matcher);
  }

  private String replaceReverse(String origin, Matcher matcher) {
    IntArrayList startIndexList = new IntArrayList();
    IntArrayList endIndexList = new IntArrayList();
    List<String> expandedReplacements = hasReplacementMeta ? new ArrayList<>() : null;
    while (matcher.find()) {
      startIndexList.add(matcher.start());
      endIndexList.add(matcher.end());
      if (hasReplacementMeta) {
        StringBuilder expanded = new StringBuilder();
        appendExpandedReplacement(expanded, matcher, origin, replace);
        expandedReplacements.add(expanded.toString());
      }
    }
    int totalMatches = startIndexList.size();
    if (totalMatches <= offset) {
      return origin;
    }
    int toMatch = totalMatches - offset;
    int fromMatch = limit == -1 ? 0 : Math.max(0, toMatch - limit);
    StringBuilder result = new StringBuilder(origin.length());
    int cursor = 0;
    for (int i = fromMatch; i < toMatch; i++) {
      // Copy slices from the raw String so output construction does not charge BoundedCharSequence
      result.append(origin, cursor, startIndexList.get(i));
      result.append(hasReplacementMeta ? expandedReplacements.get(i) : replace);
      cursor = endIndexList.get(i);
    }
    result.append(origin, cursor, origin.length());
    return result.toString();
  }

  private String replaceForward(String origin, Matcher matcher) {
    StringBuilder result = null;
    int cursor = 0;
    int matchIndex = 0;
    int replacedCount = 0;
    while ((limit == -1 || replacedCount < limit) && matcher.find()) {
      if (matchIndex++ >= offset) {
        if (result == null) {
          result = new StringBuilder(origin.length());
        }
        result.append(origin, cursor, matcher.start());
        appendReplacement(result, matcher, origin);
        cursor = matcher.end();
        replacedCount++;
      }
    }
    if (result == null) {
      return origin;
    }
    result.append(origin, cursor, origin.length());
    return result.toString();
  }

  private void appendReplacement(StringBuilder result, Matcher matcher, String origin) {
    if (hasReplacementMeta) {
      appendExpandedReplacement(result, matcher, origin, replace);
    } else {
      result.append(replace);
    }
  }

  private static void appendExpandedReplacement(
      StringBuilder result, Matcher matcher, String origin, String replacement) {
    int cursor = 0;
    while (cursor < replacement.length()) {
      char nextChar = replacement.charAt(cursor);
      if (nextChar == '\\') {
        cursor = appendEscapedChar(result, replacement, cursor);
      } else if (nextChar == '$') {
        cursor = appendGroupReference(result, matcher, origin, replacement, cursor);
      } else {
        result.append(nextChar);
        cursor++;
      }
    }
  }

  private static int appendEscapedChar(
      StringBuilder result, String replacement, int backslashIndex) {
    int nextIndex = backslashIndex + 1;
    if (nextIndex == replacement.length()) {
      throw new IllegalArgumentException(
          LibraryUdfMessages.EXCEPTION_CHARACTER_TO_BE_ESCAPED_IS_MISSING_C97FB1AB);
    }
    result.append(replacement.charAt(nextIndex));
    return nextIndex + 1;
  }

  private static int appendGroupReference(
      StringBuilder result, Matcher matcher, String origin, String replacement, int dollarIndex) {
    int nextIndex = dollarIndex + 1;
    if (nextIndex == replacement.length()) {
      throw new IllegalArgumentException(
          LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE);
    }
    if (replacement.charAt(nextIndex) == '{') {
      return appendNamedGroup(result, matcher, origin, replacement, nextIndex + 1);
    }
    return appendNumberedGroup(result, matcher, origin, replacement, nextIndex);
  }

  private static int appendNamedGroup(
      StringBuilder result, Matcher matcher, String origin, String replacement, int nameStart) {
    int closingBrace = replacement.indexOf('}', nameStart);
    if (closingBrace < 0) {
      throw new IllegalArgumentException(
          LibraryUdfMessages.EXCEPTION_NAMED_CAPTURING_GROUP_IS_MISSING_TRAILING_5B98E9CA);
    }
    String name = replacement.substring(nameStart, closingBrace);
    appendGroupSpan(result, origin, matcher.start(name), matcher.end(name));
    return closingBrace + 1;
  }

  private static int appendNumberedGroup(
      StringBuilder result,
      Matcher matcher,
      String origin,
      String replacement,
      int firstDigitIndex) {
    int refNum = replacement.charAt(firstDigitIndex) - '0';
    if (refNum < 0 || refNum > 9) {
      throw new IllegalArgumentException(
          LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE);
    }
    int cursor = firstDigitIndex + 1;
    int groupCount = matcher.groupCount();
    while (cursor < replacement.length()) {
      int nextDigit = replacement.charAt(cursor) - '0';
      if (nextDigit < 0 || nextDigit > 9 || refNum * 10 + nextDigit > groupCount) {
        break;
      }
      refNum = refNum * 10 + nextDigit;
      cursor++;
    }
    appendGroupSpan(result, origin, matcher.start(refNum), matcher.end(refNum));
    return cursor;
  }

  private static void appendGroupSpan(
      StringBuilder result, String origin, int groupStart, int groupEnd) {
    if (groupStart != -1 && groupEnd != -1) {
      result.append(origin, groupStart, groupEnd);
    }
  }
}
