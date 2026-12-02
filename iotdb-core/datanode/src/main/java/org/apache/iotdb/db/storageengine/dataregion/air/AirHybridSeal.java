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

package org.apache.iotdb.db.storageengine.dataregion.air;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.utils.CommonDateTimeUtils;
import org.apache.iotdb.commons.utils.TimePartitionUtils;

/**
 * State of AIR's hybrid seal for one data region.
 *
 * <p>The region keeps {@code maxTime} (T_max), the largest timestamp it has observed. A seal check
 * seals a time partition P with exclusive end boundary end(P) as soon as either trigger holds:
 *
 * <ul>
 *   <li>watermark (primary): {@code maxTime - grace >= end(P)};
 *   <li>timeout (fallback): {@code now >= end(P) + timeout}, where {@code now} is the wall-clock
 *       time.
 * </ul>
 *
 * <p>Both conditions are monotone in end(P), and neither T_max nor the wall-clock time moves
 * backwards, so the partitions sealed so far are exactly those whose end boundary does not exceed
 * the seal frontier {@code max(maxTime - grace, now - timeout)} of the latest check. A write routed
 * to a sealed partition is late: the data region stores it in the unsequence file of the partition.
 *
 * <p>Timestamps, the grace period and the timeout are in the timestamp precision of the database.
 * This class is not thread-safe; the data region accesses it under its insert lock.
 */
public class AirHybridSeal {

  /** The largest timestamp observed by the data region, from writes and sealed TsFiles. */
  private long maxTime = Long.MIN_VALUE;

  /** Time partitions whose end boundary does not exceed this frontier have been sealed. */
  private long sealFrontier = Long.MIN_VALUE;

  /** Takes the timestamp of a write, or the end time of a sealed TsFile, into account. */
  public void observe(long time) {
    if (time > maxTime) {
      maxTime = time;
    }
  }

  public long getMaxTime() {
    return maxTime;
  }

  public long getSealFrontier() {
    return sealFrontier;
  }

  /** Advances the seal frontier for a check at wall-clock time {@code now}. */
  public void advanceSealFrontier(long now, long grace, long timeout) {
    final long frontier = Math.max(getWatermark(grace), subtractSaturated(now, timeout));
    if (frontier > sealFrontier) {
      sealFrontier = frontier;
    }
  }

  /** Returns whether the time partition ending at {@code partitionEndTime} has been sealed. */
  public boolean isSealed(long partitionEndTime) {
    return partitionEndTime <= sealFrontier;
  }

  /**
   * Returns the trigger that seals the time partition ending at {@code partitionEndTime}, which
   * must have been sealed. The watermark trigger takes precedence over the timeout fallback.
   */
  public AirSealTrigger getTrigger(long partitionEndTime, long grace) {
    return getWatermark(grace) >= partitionEndTime
        ? AirSealTrigger.WATERMARK
        : AirSealTrigger.TIMEOUT;
  }

  private long getWatermark(long grace) {
    return subtractSaturated(maxTime, grace);
  }

  /** Returns the exclusive end boundary of the time partition with the given id. */
  public static long getPartitionEndTime(long timePartitionId) {
    final long origin = CommonDescriptor.getInstance().getConfig().getTimePartitionOrigin();
    final long interval = TimePartitionUtils.getTimePartitionInterval();
    try {
      return Math.addExact(Math.multiplyExact(Math.addExact(timePartitionId, 1), interval), origin);
    } catch (ArithmeticException e) {
      return timePartitionId < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
    }
  }

  /** Converts a duration in ms to the timestamp precision of the database. */
  public static long toTimestampPrecision(long durationMs) {
    return CommonDateTimeUtils.convertMilliTimeWithPrecision(
        durationMs, CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
  }

  /**
   * Returns the timeout of the fallback trigger in the timestamp precision of the database: the
   * configured value, or, if that is negative, twice the time partition interval but no less than
   * the grace period.
   */
  public static long getTimeout(long configuredTimeoutMs, long grace) {
    if (configuredTimeoutMs >= 0) {
      return toTimestampPrecision(configuredTimeoutMs);
    }
    final long interval = TimePartitionUtils.getTimePartitionInterval();
    final long twiceInterval = interval > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : 2 * interval;
    return Math.max(twiceInterval, grace);
  }

  private static long subtractSaturated(long minuend, long subtrahend) {
    final long result = minuend - subtrahend;
    // overflow iff the operands have different signs and the result's sign differs from minuend's
    if (((minuend ^ subtrahend) & (minuend ^ result)) < 0) {
      return minuend < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
    }
    return result;
  }
}
