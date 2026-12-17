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

package org.apache.iotdb.db.schemaengine.schemaregion.variantcolumn;

import org.apache.tsfile.enums.TSDataType;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

public interface IVariantColumnStore {

  int initDeviceVarColumn(
      final String tableName,
      final List<String> columnNames,
      final List<TSDataType> typeList,
      int variantColumnNum);

  /**
   * Bind the given types for an existing device. A column whose slot is still {@link
   * TSDataType#UNKNOWN} is bound to the given type; a column already bound to the same type counts
   * as success; a column already bound to a different type is kept unchanged and reported as a
   * conflict.
   *
   * @param typeList a {@code null} element means the column does not bind in this call
   * @return null if every requested column is bound to the requested type (or already was); the
   *     bound type of every variant column of the device after this call, keyed by column name with
   *     {@link TSDataType#UNKNOWN} for unbound columns, if any requested column conflicts with an
   *     existing binding
   */
  Map<String, TSDataType> addDeviceVarColumn(
      final String tableName,
      final int varColumnPointer,
      final List<String> columnNames,
      final List<TSDataType> typeList);

  /**
   * Get the bound types of all variant columns of one device.
   *
   * @return variant column name -> bound type, including {@link TSDataType#UNKNOWN} for unbound
   *     columns; invalid or recycled pointer maps every column to {@link TSDataType#UNKNOWN}; empty
   *     if the table has no variant column header
   */
  Map<String, TSDataType> getDeviceVarColumns(final String tableName, final int varColumnPointer);

  /**
   * Drop a variant column: reset its slot to {@link TSDataType#UNKNOWN} in every given device type
   * array, then remove the column from the table header and mark its slot as free for reuse. Both
   * steps run under one write lock.
   *
   * @param devicePointers pointers of the devices of the table, collected by traversing the table
   *     subtree
   * @return the freed slot index, or -1 if the table or the column does not exist
   */
  int dropDeviceVarColumn(
      final String tableName, final String columnName, final Set<Integer> devicePointers);

  /**
   * Release one device's variant type array slot in {@code variantColumnType} when the device is
   * deleted, so that the slot can be reused by a later device.
   *
   * @return the released pointer, or -1 if the pointer is invalid or already released
   */
  int removeDeviceVarColumn(final String tableName, final int pointer);

  void clear();

  boolean createSnapshot(final File targetDir);

  void loadFromSnapshot(final File snapshotDir) throws IOException;
}
