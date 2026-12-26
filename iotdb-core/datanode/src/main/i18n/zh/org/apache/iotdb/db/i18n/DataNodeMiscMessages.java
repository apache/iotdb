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

package org.apache.iotdb.db.i18n;

/** Compile-time i18n constants for DataNode region management. */
public final class DataNodeMiscMessages {

  private DataNodeMiscMessages() {}

  public static final String CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH =
      "创建 Schema Region {} 失败，因为路径非法。";
  public static final String CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH_MSG =
      "创建 Schema Region 失败，因为存储组路径非法。";
  public static final String CREATE_SCHEMA_REGION_FAILED = "创建 Schema Region {} 失败，原因：{}";
  public static final String CREATE_SCHEMA_REGION_FAILED_FMT = "创建 Schema Region 失败，原因：%s";
  public static final String SCHEMA_REGION_ALREADY_EXISTS_FMT = "SchemaRegion %d 已存在。";
  public static final String CREATE_DATA_REGION_FAILED = "创建 Data Region {} 失败，原因：{}";
  public static final String CREATE_DATA_REGION_FAILED_FMT = "创建 Data Region 失败，原因：%s";
  public static final String DATA_REGION_ALREADY_EXISTS_FMT = "DataRegion %d 已存在。";
  public static final String START_CREATE_NEW_REGION = "开始创建新 Region {}";
  public static final String CREATE_NEW_REGION_ERROR = "创建新 Region {} 失败";
  public static final String CREATE_NEW_REGION_ERROR_FMT = "创建新 region %s 错误，异常：%s";
  public static final String CREATE_NEW_REGION_SUCCEED_FMT = "创建新 region %s 成功";
  public static final String SUCCEED_CREATE_NEW_REGION = "成功创建新 Region {}";
  public static final String METADATA_ERROR = "{}: 元数据错误：";
}
