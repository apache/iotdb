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

import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;

final class Arguments {
  private Arguments() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  static void require(boolean condition, String message, Object... args) {
    if (!condition) {
      throw new UDFArgumentNotValidException(String.format(message, args));
    }
  }

  static void limit(long amount, int max, String function, String unit) {
    require(
        amount <= max,
        LibraryUdfMessages
            .EXCEPTION_FUNCTION_ARG_EXCEEDED_THE_LIMIT_OF_ARG_ARG_REDUCE_THE_INPUT_RANGE_OR_PARTITION_SIZE_0F0B5A27,
        function,
        max,
        unit);
  }

  static boolean timeType(Type t) {
    return t == Type.TIMESTAMP || t == Type.INT64;
  }

  static boolean stringType(Type t) {
    return t == Type.STRING || t == Type.TEXT;
  }

  static double number(Record row, int i) {
    if (row.isNull(i)) {
      return Double.NaN;
    }
    return switch (row.getDataType(i)) {
      case INT32 -> row.getInt(i);
      case INT64 -> row.getLong(i);
      case FLOAT -> row.getFloat(i);
      case DOUBLE -> row.getDouble(i);
      default ->
          throw new UDFArgumentNotValidException(
              String.format(
                  LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099,
                  i,
                  row.getDataType(i)));
    };
  }
}
