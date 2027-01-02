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
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** This function replaces substring according to regex parameter from an input series. */
public class UDTFRegexReplace implements UDTF {

  private Pattern pattern;
  private String replace;
  private boolean hasReplacementMeta;
  private List<ReplacementToken> replacementTokens;
  private List<String> namedGroupNames;
  private int limit;
  private int offset;
  private boolean reverse;

  @Override
  public void validate(UDFParameterValidator validator) throws Exception {
    validator
        .validateInputSeriesNumber(1)
        .validateInputSeriesDataType(0, Type.TEXT)
        .validate(
            regex -> ((String) regex).length() > 0,
            LibraryUdfMessages.EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AED1BC73,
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

  @Override
  public void beforeStart(UDFParameters udfParameters, UDTFConfigurations udtfConfigurations)
      throws Exception {
    pattern = Pattern.compile(udfParameters.getString("regex"));
    replace = udfParameters.getString("replace");
    hasReplacementMeta = replace.indexOf('$') >= 0 || replace.indexOf('\\') >= 0;
    if (hasReplacementMeta) {
      List<ReplacementToken> tokens = new ArrayList<>();
      Set<String> names = new LinkedHashSet<>();
      parseReplacement(replace, pattern.matcher("").groupCount(), tokens, names);
      replacementTokens = tokens;
      namedGroupNames = new ArrayList<>(names);
    }
    limit = udfParameters.getIntOrDefault("limit", -1);
    offset = udfParameters.getIntOrDefault("offset", 0);
    reverse = udfParameters.getBooleanOrDefault("reverse", false);
    udtfConfigurations
        .setAccessStrategy(new MappableRowByRowAccessStrategy())
        .setOutputDataType(Type.TEXT);
  }

  @Override
  public void transform(Row row, PointCollector collector) throws Exception {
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
    List<MatchSnapshot> snapshots = hasReplacementMeta ? new ArrayList<>() : null;
    while (matcher.find()) {
      startIndexList.add(matcher.start());
      endIndexList.add(matcher.end());
      if (hasReplacementMeta) {
        snapshots.add(MatchSnapshot.capture(matcher, namedGroupNames));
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
      if (hasReplacementMeta) {
        appendExpandedReplacement(result, origin, snapshots.get(i));
      } else {
        result.append(replace);
      }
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
    GroupSpanSource spans = hasReplacementMeta ? new MatcherGroupSpanSource(matcher) : null;
    while ((limit == -1 || replacedCount < limit) && matcher.find()) {
      if (matchIndex++ >= offset) {
        if (result == null) {
          result = new StringBuilder(origin.length());
        }
        result.append(origin, cursor, matcher.start());
        if (hasReplacementMeta) {
          appendExpandedReplacement(result, origin, spans);
        } else {
          result.append(replace);
        }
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

  private void appendExpandedReplacement(
      StringBuilder result, String origin, GroupSpanSource spans) {
    for (ReplacementToken token : replacementTokens) {
      if (token.type == ReplacementToken.LITERAL) {
        result.append(token.text);
      } else if (token.type == ReplacementToken.NUMBERED_GROUP) {
        if (token.group > spans.groupCount()) {
          throw new IllegalArgumentException(
              LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE);
        }
        appendGroupSpan(result, origin, spans.groupStart(token.group), spans.groupEnd(token.group));
      } else {
        int groupStart;
        int groupEnd;
        try {
          groupStart = spans.groupStart(token.text);
          groupEnd = spans.groupEnd(token.text);
        } catch (IllegalArgumentException e) {
          throw new IllegalArgumentException(
              LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE, e);
        }
        appendGroupSpan(result, origin, groupStart, groupEnd);
      }
    }
  }

  private static void parseReplacement(
      String replacement,
      int groupCount,
      List<ReplacementToken> tokens,
      Set<String> namedGroupNames) {
    StringBuilder literal = new StringBuilder();
    int cursor = 0;
    while (cursor < replacement.length()) {
      char nextChar = replacement.charAt(cursor);
      if (nextChar == '\\') {
        int escapedIndex = cursor + 1;
        if (escapedIndex == replacement.length()) {
          throw new IllegalArgumentException(
              LibraryUdfMessages.EXCEPTION_CHARACTER_TO_BE_ESCAPED_IS_MISSING_C97FB1AB);
        }
        literal.append(replacement.charAt(escapedIndex));
        cursor = escapedIndex + 1;
      } else if (nextChar == '$') {
        flushLiteral(tokens, literal);
        cursor = parseGroupReference(replacement, groupCount, cursor, tokens, namedGroupNames);
      } else {
        literal.append(nextChar);
        cursor++;
      }
    }
    flushLiteral(tokens, literal);
  }

  private static int parseGroupReference(
      String replacement,
      int groupCount,
      int dollarIndex,
      List<ReplacementToken> tokens,
      Set<String> namedGroupNames) {
    int nextIndex = dollarIndex + 1;
    if (nextIndex == replacement.length()) {
      throw new IllegalArgumentException(
          LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE);
    }
    if (replacement.charAt(nextIndex) == '{') {
      int nameStart = nextIndex + 1;
      int closingBrace = replacement.indexOf('}', nameStart);
      if (closingBrace < 0) {
        throw new IllegalArgumentException(
            LibraryUdfMessages.EXCEPTION_NAMED_CAPTURING_GROUP_IS_MISSING_TRAILING_5B98E9CA);
      }
      String name = replacement.substring(nameStart, closingBrace);
      tokens.add(ReplacementToken.namedGroup(name));
      namedGroupNames.add(name);
      return closingBrace + 1;
    }
    int refNum = replacement.charAt(nextIndex) - '0';
    if (refNum < 0 || refNum > 9) {
      throw new IllegalArgumentException(
          LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE);
    }
    int cursor = nextIndex + 1;
    while (cursor < replacement.length()) {
      int nextDigit = replacement.charAt(cursor) - '0';
      if (nextDigit < 0 || nextDigit > 9 || refNum * 10 + nextDigit > groupCount) {
        break;
      }
      refNum = refNum * 10 + nextDigit;
      cursor++;
    }
    tokens.add(ReplacementToken.numberedGroup(refNum));
    return cursor;
  }

  private static void flushLiteral(List<ReplacementToken> tokens, StringBuilder literal) {
    if (literal.length() > 0) {
      tokens.add(ReplacementToken.literal(literal.toString()));
      literal.setLength(0);
    }
  }

  private static void appendGroupSpan(
      StringBuilder result, String origin, int groupStart, int groupEnd) {
    if (groupStart != -1 && groupEnd != -1) {
      result.append(origin, groupStart, groupEnd);
    }
  }

  private interface GroupSpanSource {

    int groupCount();

    int groupStart(int group);

    int groupEnd(int group);

    int groupStart(String name);

    int groupEnd(String name);
  }

  private static final class MatcherGroupSpanSource implements GroupSpanSource {

    private final Matcher matcher;

    private MatcherGroupSpanSource(Matcher matcher) {
      this.matcher = matcher;
    }

    @Override
    public int groupCount() {
      return matcher.groupCount();
    }

    @Override
    public int groupStart(int group) {
      return matcher.start(group);
    }

    @Override
    public int groupEnd(int group) {
      return matcher.end(group);
    }

    @Override
    public int groupStart(String name) {
      return matcher.start(name);
    }

    @Override
    public int groupEnd(String name) {
      return matcher.end(name);
    }
  }

  private static final class MatchSnapshot implements GroupSpanSource {

    private final int[] groupStarts;
    private final int[] groupEnds;
    private final Map<String, int[]> namedSpans;
    private final Map<String, IllegalArgumentException> namedErrors;

    private MatchSnapshot(
        int[] groupStarts,
        int[] groupEnds,
        Map<String, int[]> namedSpans,
        Map<String, IllegalArgumentException> namedErrors) {
      this.groupStarts = groupStarts;
      this.groupEnds = groupEnds;
      this.namedSpans = namedSpans;
      this.namedErrors = namedErrors;
    }

    private static MatchSnapshot capture(Matcher matcher, List<String> namedGroupNames) {
      int groupCount = matcher.groupCount();
      int[] groupStarts = new int[groupCount + 1];
      int[] groupEnds = new int[groupCount + 1];
      for (int group = 0; group <= groupCount; group++) {
        groupStarts[group] = matcher.start(group);
        groupEnds[group] = matcher.end(group);
      }
      Map<String, int[]> namedSpans = null;
      Map<String, IllegalArgumentException> namedErrors = null;
      for (String name : namedGroupNames) {
        try {
          int groupStart = matcher.start(name);
          int groupEnd = matcher.end(name);
          if (namedSpans == null) {
            namedSpans = new HashMap<>();
          }
          namedSpans.put(name, new int[] {groupStart, groupEnd});
        } catch (IllegalArgumentException e) {
          if (namedErrors == null) {
            namedErrors = new HashMap<>();
          }
          namedErrors.put(name, e);
        }
      }
      return new MatchSnapshot(groupStarts, groupEnds, namedSpans, namedErrors);
    }

    @Override
    public int groupCount() {
      return groupStarts.length - 1;
    }

    @Override
    public int groupStart(int group) {
      return groupStarts[group];
    }

    @Override
    public int groupEnd(int group) {
      return groupEnds[group];
    }

    @Override
    public int groupStart(String name) {
      return getNamedSpan(name)[0];
    }

    @Override
    public int groupEnd(String name) {
      return getNamedSpan(name)[1];
    }

    private int[] getNamedSpan(String name) {
      if (namedErrors != null) {
        IllegalArgumentException error = namedErrors.get(name);
        if (error != null) {
          throw error;
        }
      }
      int[] span = namedSpans == null ? null : namedSpans.get(name);
      if (span == null) {
        throw new IllegalArgumentException(
            LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE);
      }
      return span;
    }
  }

  private static final class ReplacementToken {

    private static final int LITERAL = 0;
    private static final int NUMBERED_GROUP = 1;
    private static final int NAMED_GROUP = 2;

    private final int type;
    private final String text;
    private final int group;

    private ReplacementToken(int type, String text, int group) {
      this.type = type;
      this.text = text;
      this.group = group;
    }

    private static ReplacementToken literal(String text) {
      return new ReplacementToken(LITERAL, text, -1);
    }

    private static ReplacementToken numberedGroup(int group) {
      return new ReplacementToken(NUMBERED_GROUP, null, group);
    }

    private static ReplacementToken namedGroup(String name) {
      return new ReplacementToken(NAMED_GROUP, name, -1);
    }
  }
}
