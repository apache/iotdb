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

package org.apache.iotdb.calc.execution.operator.process.gapfill;

// without month interval

import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.utils.datastructure.SortKey;

import org.apache.tsfile.enums.TSDataType;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.gapFillStartCursor;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.isWholeDayInterval;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.nextDateBin;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.nextWallClockDateBin;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.toTimestamp;

public class GapFillWGroupWoMoOperator extends AbstractGapFillWGroupOperator {

  // used when the first parameter(timeInterval) of date_bin_gapfill is like 1ns, 1us, 1ms, 1s, 1m,
  // 1h, 1d, 1w and so on which only containing time interval unit less than month
  private final long nonMonthDuration;
  // only used when the query carries a TZ() clause
  private final ZoneId zoneId;
  // whole-day bins step on the wall clock; the unadjusted cursor keeps a boundary that falls
  // into a DST gap from shifting every following cycle
  private final boolean wallClockStep;
  private final LocalDateTime initialDateTime;
  private LocalDateTime currentDateTime;

  public GapFillWGroupWoMoOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      int timeColumnIndex,
      long startTime,
      long endTime,
      Comparator<SortKey> groupKeyComparator,
      List<TSDataType> dataTypes,
      Set<Integer> groupKeyIndexSet,
      long nonMonthDuration) {
    this(
        operatorContext,
        child,
        timeColumnIndex,
        startTime,
        endTime,
        groupKeyComparator,
        dataTypes,
        groupKeyIndexSet,
        nonMonthDuration,
        null,
        false,
        0L);
  }

  public GapFillWGroupWoMoOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      int timeColumnIndex,
      long startTime,
      long endTime,
      Comparator<SortKey> groupKeyComparator,
      List<TSDataType> dataTypes,
      Set<Integer> groupKeyIndexSet,
      long nonMonthDuration,
      ZoneId zoneId,
      boolean timeZoneAware,
      long origin) {
    super(
        operatorContext,
        child,
        timeColumnIndex,
        startTime,
        endTime,
        groupKeyComparator,
        dataTypes,
        groupKeyIndexSet);
    this.nonMonthDuration = nonMonthDuration;
    this.zoneId = zoneId;
    this.wallClockStep = timeZoneAware && isWholeDayInterval(nonMonthDuration);
    this.initialDateTime =
        wallClockStep
            ? gapFillStartCursor(origin, startTime, 0, nonMonthDuration, zoneId, true)
            : null;
    this.currentDateTime = initialDateTime;
  }

  @Override
  void nextTime() {
    if (wallClockStep) {
      this.currentDateTime = nextWallClockDateBin(nonMonthDuration, this.currentDateTime);
      this.currentTime = toTimestamp(this.currentDateTime, zoneId);
    } else {
      // sub-day bins keep a constant physical width
      this.currentTime = nextDateBin(nonMonthDuration, this.currentTime);
    }
  }

  @Override
  void resetTimeState() {
    this.currentDateTime = initialDateTime;
  }
}
