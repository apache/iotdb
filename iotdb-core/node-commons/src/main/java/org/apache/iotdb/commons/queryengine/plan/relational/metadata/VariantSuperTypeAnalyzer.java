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

package org.apache.iotdb.commons.queryengine.plan.relational.metadata;

import org.apache.iotdb.commons.i18n.QueryMessages;

import org.apache.tsfile.read.common.type.Type;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.tsfile.read.common.type.BinaryType.TEXT;
import static org.apache.tsfile.read.common.type.BlobType.BLOB;
import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.DateType.DATE;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.FloatType.FLOAT;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.ObjectType.OBJECT;
import static org.apache.tsfile.read.common.type.StringType.STRING;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.apache.tsfile.read.common.type.UnknownType.UNKNOWN;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;

/**
 * Computes the least-common-type of a VARIANT column's actual device types (the "superType") by
 * folding the device types one at a time with {@link #superType(Type, Type)}, so #indexScan's
 * fetchSchema derives the superType while devices are produced without a second pass. The
 * combination rules live in a Map like the arithmetic type resolvers ({@code AdditionResolver}
 * etc.):
 *
 * <ul>
 *   <li>identical types resolve to themselves; the numeric family widens (INT32&lt;INT64&lt;FLOAT
 *       &lt;DOUBLE);
 *   <li>UNKNOWN combines with any registered scalar type to that type: it is the identity of the
 *       fold, both as the initial accumulator and as the type reported for a device whose VARIANT
 *       type could not be resolved;
 *   <li>any other pair not in the Map has no comparable common type and yields {@code null} (e.g.
 *       the numeric and text families mixed);
 *   <li>a device-internal mixed VARIANT has no uniform type and yields {@code null} like any other
 *       incomparable pair, so fetchSchema does not fail for queries that do not need a superType.
 * </ul>
 */
public final class VariantSuperTypeAnalyzer {

  private static final Map<Type, Map<Type, Type>> SUPER_TYPE_MAP = new HashMap<>();

  static {
    // numeric family widening; identical types are their own superType
    addSuperType(INT32, INT32, INT32);
    addSuperType(INT32, INT64, INT64);
    addSuperType(INT64, INT32, INT64);
    addSuperType(INT32, FLOAT, FLOAT);
    addSuperType(FLOAT, INT32, FLOAT);
    addSuperType(INT32, DOUBLE, DOUBLE);
    addSuperType(DOUBLE, INT32, DOUBLE);
    addSuperType(INT64, INT64, INT64);
    // float cannot hold every long value, so INT64 mixed with FLOAT widens to DOUBLE
    addSuperType(INT64, FLOAT, DOUBLE);
    addSuperType(FLOAT, INT64, DOUBLE);
    addSuperType(INT64, DOUBLE, DOUBLE);
    addSuperType(DOUBLE, INT64, DOUBLE);
    addSuperType(FLOAT, FLOAT, FLOAT);
    addSuperType(FLOAT, DOUBLE, DOUBLE);
    addSuperType(DOUBLE, FLOAT, DOUBLE);
    addSuperType(DOUBLE, DOUBLE, DOUBLE);

    // other scalar types only combine with themselves
    addSuperType(BOOLEAN, BOOLEAN, BOOLEAN);
    addSuperType(TEXT, TEXT, TEXT);
    addSuperType(STRING, STRING, STRING);
    addSuperType(BLOB, BLOB, BLOB);
    addSuperType(OBJECT, OBJECT, OBJECT);
    addSuperType(DATE, DATE, DATE);
    addSuperType(TIMESTAMP, TIMESTAMP, TIMESTAMP);
  }

  private VariantSuperTypeAnalyzer() {}

  private static void addSuperType(Type left, Type right, Type result) {
    SUPER_TYPE_MAP.computeIfAbsent(left, k -> new HashMap<>()).put(right, result);
  }

  /**
   * Least-common-superType of the current superType and the next device type. {@code null} means
   * the pair has no comparable common type; {@code null} combined with anything stays {@code null}.
   *
   * <p>Both arguments are scalar device-level actual types or UNKNOWN; a device-internal mixed
   * {@code VARIANT} has no uniform type and folds to {@code null}.
   */
  public static Type superType(Type currentSuperType, Type nextType) {
    // A null accumulator means the column is already incomparable; it absorbs anything.
    if (nextType == null || VARIANT.equals(nextType)) {
      // a device-internal mixed VARIANT has no uniform type, so the column has no superType
      return null;
    }
    if (currentSuperType == null) {
      return null;
    }
    checkArgument(
        currentSuperType == UNKNOWN || SUPER_TYPE_MAP.containsKey(currentSuperType),
        QueryMessages.EXCEPTION_UNEXPECTED_VARIANT_TYPE_HERE_D3510288);

    if (currentSuperType == UNKNOWN) {
      return nextType;
    }

    if (nextType == UNKNOWN) {
      return currentSuperType;
    }

    return SUPER_TYPE_MAP.getOrDefault(currentSuperType, Collections.emptyMap()).get(nextType);
  }
}
