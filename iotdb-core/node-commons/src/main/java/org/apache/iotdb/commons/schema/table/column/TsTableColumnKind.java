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

package org.apache.iotdb.commons.schema.table.column;

import org.apache.tsfile.enums.TSDataType;

public enum TsTableColumnKind {
  FIELD((byte) 0),
  ATTRIBUTE((byte) 1),
  VARIANT((byte) 2);

  private final byte value;

  TsTableColumnKind(final byte value) {
    this.value = value;
  }

  public byte getValue() {
    return value;
  }

  public static TsTableColumnKind deserialize(final byte value) {
    switch (value) {
      case 0:
        return FIELD;
      case 1:
        return ATTRIBUTE;
      case 2:
        return VARIANT;
      default:
        throw new IllegalArgumentException(String.valueOf(value));
    }
  }

  public static TsTableColumnKind fromColumnSchema(final TsTableColumnSchema columnSchema) {
    if (TsTableColumnCategory.ATTRIBUTE.equals(columnSchema.getColumnCategory())) {
      return ATTRIBUTE;
    }
    return TSDataType.VARIANT.equals(columnSchema.getDataType()) ? VARIANT : FIELD;
  }
}
