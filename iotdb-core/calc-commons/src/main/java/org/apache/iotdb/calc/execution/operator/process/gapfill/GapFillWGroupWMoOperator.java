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
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.nextWallClockDateBin;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.toTimestamp;

// with month interval
public class GapFillWGroupWMoOperator extends AbstractGapFillWGroupOperator {

  // used when the first parameter(timeInterval) of date_bin_gapfill is like 1y, 1mo, 1y1mo which
  // only containing time interval unit larger than month
  private final int monthDuration;
  private final ZoneId zoneId;
  // the unadjusted cursor keeps a boundary that falls into a DST gap from shifting the cycles
  private final LocalDateTime initialDateTime;
  private LocalDateTime currentDateTime;

  public GapFillWGroupWMoOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      int timeColumnIndex,
      long startTime,
      long endTime,
      Comparator<SortKey> groupKeyComparator,
      List<TSDataType> dataTypes,
      Set<Integer> groupKeyIndexSet,
      int monthDuration,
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
    this.monthDuration = monthDuration;
    this.zoneId = zoneId;
    this.initialDateTime =
        gapFillStartCursor(origin, startTime, monthDuration, 0, zoneId, timeZoneAware);
    this.currentDateTime = initialDateTime;
  }

  @Override
  void nextTime() {
    this.currentDateTime = nextWallClockDateBin(monthDuration, this.currentDateTime);
    this.currentTime = toTimestamp(this.currentDateTime, zoneId);
  }

  @Override
  void resetTimeState() {
    this.currentDateTime = initialDateTime;
  }
}
