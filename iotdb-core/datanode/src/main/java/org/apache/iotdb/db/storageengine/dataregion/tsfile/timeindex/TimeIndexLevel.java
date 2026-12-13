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

package org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex;

import org.apache.iotdb.commons.conf.StandaloneMode;
import org.apache.iotdb.db.i18n.StorageEngineMessages;

import org.apache.tsfile.file.metadata.IDeviceID;

import java.util.Map;

public enum TimeIndexLevel {
  /** v0.12 file to time index (small memory foot print) */
  V012_FILE_TIME_INDEX,

  /** plain device to time index (large memory foot print) */
  PLAIN_DEVICE_TIME_INDEX,

  /** file to time index (small memory foot print) */
  FILE_TIME_INDEX,

  /** array device to time index (large memory foot print) */
  ARRAY_DEVICE_TIME_INDEX;

  public ITimeIndex getTimeIndex() {
    return getTimeIndex(true);
  }

  public ITimeIndex getTimeIndex(boolean canonicalize) {
    switch (this) {
      case V012_FILE_TIME_INDEX:
        throw new IllegalStateException(
            StorageEngineMessages.V012_FILE_TIME_INDEX_SHOULD_NEVER_APPEAR);
      case PLAIN_DEVICE_TIME_INDEX:
        return new PlainDeviceTimeIndex();
      case FILE_TIME_INDEX:
        return new FileTimeIndex();
      case ARRAY_DEVICE_TIME_INDEX:
      default:
        return canonicalize ? createArrayDeviceTimeIndex() : new ArrayDeviceTimeIndex();
    }
  }

  public static ArrayDeviceTimeIndex createArrayDeviceTimeIndex() {
    return StandaloneMode.isEnabled()
        ? new StandaloneArrayDeviceTimeIndex()
        : new ArrayDeviceTimeIndex();
  }

  public static ArrayDeviceTimeIndex createArrayDeviceTimeIndex(
      Map<IDeviceID, Integer> deviceToIndex, long[] startTimes, long[] endTimes) {
    return StandaloneMode.isEnabled()
        ? new StandaloneArrayDeviceTimeIndex(deviceToIndex, startTimes, endTimes)
        : new ArrayDeviceTimeIndex(deviceToIndex, startTimes, endTimes);
  }

  public static TimeIndexLevel valueOf(int ordinal) {
    if (ordinal < 0 || ordinal >= values().length) {
      throw new IndexOutOfBoundsException(StorageEngineMessages.INVALID_ORDINAL);
    }
    return values()[ordinal];
  }
}
