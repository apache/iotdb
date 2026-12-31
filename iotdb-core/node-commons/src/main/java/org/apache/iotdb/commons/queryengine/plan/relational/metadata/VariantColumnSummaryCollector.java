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

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.tsfile.read.common.type.UnknownType.UNKNOWN;

/**
 * Streams the actual device types of VARIANT columns during fetchSchema and freezes them into a
 * {@link VariantColumnSummary} list on {@link #finish()}.
 *
 * <p>The superType is folded while devices arrive: each fed device type is combined with the
 * column's running superType through {@link VariantSuperTypeAnalyzer#superType(Type, Type)}, so no
 * second pass over the devices is needed. {@link TSDataType#UNKNOWN} (metadata could not resolve a
 * device's VARIANT type) combines with any type to that type; a column whose devices only reported
 * UNKNOWN keeps the initial UNKNOWN accumulator and freezes to a {@code null} superType
 * (unresolved, distinguishable from a provably mixed column by {@code actualTypes}).
 *
 * <p>One instance lives for one indexScan call; it is fed once per produced device (including
 * spilled / remote devices).
 */
public final class VariantColumnSummaryCollector {

  private final List<String> variantColumns;
  private final List<Set<TSDataType>> actualTypesPerColumn;
  // running superType per column; UNKNOWN (the identity) before any device type is seen
  private final List<Type> superTypePerColumn;

  public VariantColumnSummaryCollector(List<String> variantColumns) {
    this.variantColumns = variantColumns;
    this.actualTypesPerColumn = new ArrayList<>(variantColumns.size());
    this.superTypePerColumn = new ArrayList<>(variantColumns.size());
    for (int i = 0; i < variantColumns.size(); i++) {
      actualTypesPerColumn.add(new HashSet<>());
      superTypePerColumn.add(UNKNOWN);
    }
  }

  /** Fed once per device. {@code perColumnTypes} aligns with the variantColumns by position. */
  public void collect(TSDataType[] perColumnTypes) {
    if (perColumnTypes == null || perColumnTypes.length != variantColumns.size()) {
      throw new IllegalArgumentException(
          QueryMessages.EXCEPTION_VARIANT_TYPE_ARRAY_LENGTH_MISMATCH);
    }
    for (int i = 0; i < perColumnTypes.length; i++) {
      TSDataType type = perColumnTypes[i];
      if (type == null) {
        continue;
      }
      actualTypesPerColumn.get(i).add(type);
      superTypePerColumn.set(
          i,
          VariantSuperTypeAnalyzer.superType(superTypePerColumn.get(i), TypeFactory.getType(type)));
    }
  }

  public List<VariantColumnSummary> finish() {
    List<VariantColumnSummary> summaries = new ArrayList<>(variantColumns.size());
    for (int i = 0; i < variantColumns.size(); i++) {
      Type superType = superTypePerColumn.get(i);
      summaries.add(
          new VariantColumnSummary(
              variantColumns.get(i),
              // UNKNOWN survives only when every device type failed to resolve (or none arrived)
              UNKNOWN.equals(superType) ? null : superType,
              actualTypesPerColumn.get(i)));
    }
    return summaries;
  }
}
