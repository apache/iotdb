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

package org.apache.iotdb.db.queryengine.plan.relational.metadata;

import org.apache.iotdb.commons.exception.SemanticException;

import org.apache.tsfile.enums.TSDataType;

import java.util.Collections;
import java.util.List;

/**
 * This class acts as a request for device schema validation and defines the necessary information
 * interfaces.
 *
 * <p>e.g. {database"db", "t1", [["hebei", "p_1", "t_1"], ["shandong", null, "t_1"]], ["attr_1",
 * "attr_2"], [["attr_value1", "attr_value2"], ["v_1", null]]}
 *
 * <ol>
 *   <li>database = "db"
 *   <li>tableName = "t1"
 *   <li>deviceIdList = [["hebei", "p_1", "t_1"], ["shandong", null, "t_1"]]
 *   <li>attributeColumnNameList = ["attr_1", "attr_2"]
 *   <li>attributeValueList = [["attr_value1", "attr_value2"], ["v_1", null]]
 * </ol>
 */
public interface ITableDeviceSchemaValidation {

  /**
   * @return database name
   */
  String getDatabase();

  /**
   * @return table name without database name as prefix
   */
  String getTableName();

  /**
   * @return ids, without db or table name, of all involved devices
   */
  List<Object[]> getDeviceIdList();

  /**
   * @return attribute column names
   */
  List<String> getAttributeColumnNameList();

  /**
   * @return attribute values, the order of which shall be consistent with that of the provided
   *     device ids and attribute column names.
   */
  List<Object[]> getAttributeValueList();

  /**
   * @return names of the variant columns carried by this statement, in request order, empty if the
   *     statement carries no variant column.
   */
  default List<String> getVariantColumnNameList() {
    return Collections.emptyList();
  }

  /**
   * @return for each device, the concrete types written to the VARIANT columns, aligned with {@link
   *     #getVariantColumnNameList()}; a null array or a null element means the column is not
   *     written for that device. The alignment with the device list and {@link
   *     #getVariantColumnNameList()} is guaranteed by the implementation. Empty if the statement
   *     carries no variant column.
   */
  default List<TSDataType[]> getVariantColumnTypeList() {
    return Collections.emptyList();
  }

  /**
   * Replaces the concrete type written to the variant column of the device with the type bound by
   * the SchemaRegion. It is only called when the bound type differs from the written type; the
   * bound type may be incompatible with the written type, and the implementation decides whether to
   * convert the value or report a failure.
   *
   * @param deviceIndex index of the device in {@link #getDeviceIdList()}
   * @param variantColumnIndex index of the variant column in {@link #getVariantColumnNameList()}
   * @param boundType the type bound by the SchemaRegion
   */
  default void setVariantColumnType(int deviceIndex, int variantColumnIndex, TSDataType boundType) {
    // do nothing
  }

  /**
   * Validate each non-null VARIANT value against the registered type for its device and field, or
   * the first non-null input type if unbound. All-null inputs require no new binding. Check type
   * compatibility without modifying the input values.
   *
   * <p>Call after {@link #setVariantColumnType} and before reading attributes or updating device
   * metadata. With partial inserts enabled, exclude rows with no valid FIELD from attribute
   * updates.
   *
   * @throws SemanticException if a type mismatch occurs with partial inserts disabled, or if no row
   *     has a valid FIELD
   */
  default void validateVariantValues() {}
}
