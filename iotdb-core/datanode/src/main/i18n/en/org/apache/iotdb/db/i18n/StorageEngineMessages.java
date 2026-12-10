/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.i18n;

public final class StorageEngineMessages {

  private StorageEngineMessages() {}

  public static final String STORAGE_LOG_ASYNC_CLOSE_TSFILE_FILE_START_TIME_FILE_END_TIME_65020832 =
      "Async close tsfile: {}, file start time: {}, file end time: {}";

  public static final String LOG_ERROR_OCCURRED_DURING_MOVING_FILE_ARG_TO_FAIL_DIRECTORY_F40610CE =
      "Error occurred during moving file {} to fail directory.";
  public static final String LOG_FAILED_TO_READ_ACTIVE_LOAD_FAILURE_METADATA_ARG_E152544E =
      "Failed to read active LOAD failure metadata {}";

  public static final String
      LOG_FILE_RENAMING_FAILED_WHEN_LOADING_TSFILE_ORIGIN_ARG_TARGET_ARG_13205CEC =
          "File renaming failed when loading tsfile. Origin: {}, Target: {}";
  public static final String
      EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_TSFILE_ORIGIN_ARG_TARGET_ARG_BECAUSE_ARG_4A8CF51E =
          "File renaming failed when loading tsfile. Origin: %s, Target: %s, because %s";
  public static final String
      LOG_FILE_RENAMING_FAILED_WHEN_LOADING_RESOURCE_FILE_ORIGIN_ARG_TARGET_ARG_5589CD09 =
          "File renaming failed when loading .resource file. Origin: {}, Target: {}";
  public static final String
      EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_RESOURCE_FILE_ORIGIN_ARG_TARGET_ARG_BECAUSE_ARG_77B1F6DE =
          "File renaming failed when loading .resource file. Origin: %s, Target: %s, because %s";
  public static final String
      LOG_FILE_RENAMING_FAILED_WHEN_LOADING_MOD_FILE_ORIGIN_ARG_TARGET_ARG_2493B8EE =
          "File renaming failed when loading .mod file. Origin: {}, Target: {}";
  public static final String
      EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_MOD_FILE_ORIGIN_ARG_TARGET_ARG_BECAUSE_ARG_93A853C4 =
          "File renaming failed when loading .mod file. Origin: %s, Target: %s, because %s";
  public static final String LOG_CANNOT_DELETE_LOCALMODFILE_ARG_F9CD0EA6 =
      "Cannot delete localModFile {}";
  public static final String LOG_FAILED_TO_DELETE_FILE_OR_DIRECTORY_ARG_7EC21473 =
      "Failed to delete file or directory: {}";
  public static final String
      EXCEPTION_TSFILE_STRUCTURE_CORRUPTION_TSFILE_ARG_IS_STRUCTURALLY_CORRUPTED_AT_OFFSET_ARG_1_MEANS_UNKNOWN_SHA_256_ARG_ARG_71F6105D =
          "[TSFILE_STRUCTURE_CORRUPTION] TsFile %s is structurally corrupted at offset %d (-1 means unknown; SHA-256: %s): %s";
}
