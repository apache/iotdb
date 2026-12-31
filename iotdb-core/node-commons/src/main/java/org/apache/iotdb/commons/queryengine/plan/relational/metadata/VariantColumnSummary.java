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

import java.util.Objects;
import java.util.Set;

/**
 * Type summary of a single VARIANT column, computed by fetchSchema's streaming accumulation and
 * carried on {@code TableScanNode}. Consumed by the FE re-inference and the BE operator validation
 * by superType; type-family predicates on the superType use {@code CommonMetadataUtils}.
 */
public final class VariantColumnSummary {

  private final String columnName;
  // null = no common comparable type (mixed families), or unresolved (only UNKNOWN device types /
  // no device reported a type; distinguishable via actualTypes)
  private final Type superType;
  private final Set<TSDataType> actualTypes;

  public VariantColumnSummary(String columnName, Type superType, Set<TSDataType> actualTypes) {
    this.columnName =
        Objects.requireNonNull(columnName, QueryMessages.EXCEPTION_VARIANT_COLUMN_NAME_IS_NULL);
    this.superType = superType;
    this.actualTypes =
        Objects.requireNonNull(actualTypes, QueryMessages.EXCEPTION_VARIANT_ACTUAL_TYPES_IS_NULL);
  }

  public String getColumnName() {
    return columnName;
  }

  public Type getSuperType() {
    return superType;
  }

  public Set<TSDataType> getActualTypes() {
    return actualTypes;
  }
}
