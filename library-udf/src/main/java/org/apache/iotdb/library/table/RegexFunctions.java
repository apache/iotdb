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

package org.apache.iotdb.library.table;

import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.library.string.UDTFRegexReplace;
import org.apache.iotdb.udf.api.customizer.analysis.ScalarFunctionAnalysis;
import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.relational.ScalarFunction;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.utils.Binary;

import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.iotdb.library.table.Arguments.require;
import static org.apache.iotdb.library.table.Arguments.stringType;

/**
 * Scalar expressions accept patterns from literals or columns. Keep only the last compiled pattern.
 */
public final class RegexFunctions {
  private RegexFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  private abstract static class Regex implements ScalarFunction {
    private Pattern previous;

    abstract boolean valid(List<Type> types);

    abstract Object apply(Record input, String text, Pattern pattern);

    Type result(int count) {
      return Type.STRING;
    }

    @Override
    public ScalarFunctionAnalysis analyze(FunctionArguments arguments) {
      List<Type> types = arguments.getArgumentTypes();
      require(
          types.size() >= 2 && stringType(types.get(0)) && stringType(types.get(1)) && valid(types),
          LibraryUdfMessages.EXCEPTION_INVALID_ARGUMENTS_FOR_ARG_EXPECTED_ARG_08860FCB,
          sqlName(),
          signature());
      return new ScalarFunctionAnalysis.Builder().outputDataType(result(types.size())).build();
    }

    abstract String signature();

    final String sqlName() {
      return "regex" + getClass().getSimpleName().toLowerCase(Locale.ROOT);
    }

    @Override
    public Object evaluate(Record input) {
      for (int i = 0; i < input.size(); i++) {
        if (input.isNull(i)) {
          return null;
        }
      }
      String pattern = input.getString(1);
      require(!pattern.isEmpty(), LibraryUdfMessages.EXCEPTION_REGEX_SHOULD_NOT_BE_EMPTY_AED1BC73);
      if (previous == null || !previous.pattern().equals(pattern)) {
        previous = Pattern.compile(pattern);
      }
      Object output = apply(input, input.getString(0), previous);
      return output instanceof String text ? new Binary(text, TSFileConfig.STRING_CHARSET) : output;
    }
  }

  private abstract static class IndexedRegex extends Regex {
    @Override
    boolean valid(List<Type> types) {
      return types.size() == 2 || types.size() == 3 && types.get(2) == Type.INT32;
    }

    int index(Record row) {
      int value = row.size() == 2 ? 0 : row.getInt(2);
      require(
          value >= 0,
          LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099,
          "index",
          sqlName());
      return value;
    }
  }

  public static final class Match extends IndexedRegex {
    @Override
    String signature() {
      return "regexmatch(STRING, STRING[, INT32])";
    }

    @Override
    Object apply(Record input, String text, Pattern pattern) {
      int group = index(input);
      Matcher matcher = RegexUtils.matcher(pattern, text);
      return group <= matcher.groupCount() && matcher.find() ? matcher.group(group) : null;
    }
  }

  public static final class Split extends IndexedRegex {
    @Override
    String signature() {
      return "regexsplit(STRING, STRING[, INT32])";
    }

    @Override
    Type result(int count) {
      return count == 2 ? Type.INT32 : Type.STRING;
    }

    @Override
    Object apply(Record input, String text, Pattern pattern) {
      String[] parts = RegexUtils.split(pattern, text);
      if (input.size() == 2) {
        return parts.length;
      }
      int index = index(input);
      return index < parts.length ? parts[index] : null;
    }
  }

  public static final class Replace extends Regex {
    @Override
    String signature() {
      return "regexreplace(STRING, STRING, STRING[, INT32[, INT32[, BOOLEAN]]])";
    }

    @Override
    boolean valid(List<Type> types) {
      return types.size() >= 3
          && types.size() <= 6
          && stringType(types.get(2))
          && (types.size() < 4 || types.get(3) == Type.INT32)
          && (types.size() < 5 || types.get(4) == Type.INT32)
          && (types.size() < 6 || types.get(5) == Type.BOOLEAN);
    }

    @Override
    Object apply(Record input, String text, Pattern pattern) {
      int limit = input.size() > 3 ? input.getInt(3) : -1;
      int offset = input.size() > 4 ? input.getInt(4) : 0;
      require(
          limit >= -1,
          LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099,
          "limit",
          "regexreplace");
      require(
          offset >= 0,
          LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099,
          "offset",
          "regexreplace");
      return UDTFRegexReplace.replace(
          text,
          pattern,
          input.getString(2),
          limit,
          offset,
          input.size() == 6 && input.getBoolean(5));
    }
  }
}
