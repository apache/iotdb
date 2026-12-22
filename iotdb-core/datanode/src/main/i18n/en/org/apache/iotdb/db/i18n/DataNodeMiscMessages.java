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
      "Create Schema Region {} failed because path is illegal.";
  public static final String CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH_MSG =
      "Create Schema Region failed because storageGroup path is illegal.";
  public static final String CREATE_SCHEMA_REGION_FAILED =
      "Create Schema Region {} failed because {}";
  public static final String CREATE_SCHEMA_REGION_FAILED_FMT =
      "Create Schema Region failed because of %s";
  public static final String SCHEMA_REGION_ALREADY_EXISTS_FMT = "SchemaRegion %d already exists.";
  public static final String CREATE_DATA_REGION_FAILED = "Create Data Region {} failed because {}";
  public static final String CREATE_DATA_REGION_FAILED_FMT =
      "Create Data Region failed because of %s";
  public static final String DATA_REGION_ALREADY_EXISTS_FMT = "DataRegion %d already exists.";
  public static final String START_CREATE_NEW_REGION = "start to create new region {}";
  public static final String CREATE_NEW_REGION_ERROR = "create new region {} error";
  public static final String CREATE_NEW_REGION_ERROR_FMT =
      "create new region %s error,  exception:%s";
  public static final String CREATE_NEW_REGION_SUCCEED_FMT = "create new region %s succeed";
  public static final String SUCCEED_CREATE_NEW_REGION = "succeed to create new region {}";
  public static final String METADATA_ERROR = "{}: MetaData error: ";
}
