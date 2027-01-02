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

package org.apache.iotdb.library.dprofile;

import org.apache.iotdb.library.util.Util;
import org.apache.iotdb.udf.api.UDTF;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameterValidator;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.customizer.strategy.RowByRowAccessStrategy;
import org.apache.iotdb.udf.api.type.Type;

/** This function calculates skew of input series. */
public class UDAFSkew implements UDTF {
  private long count = 0;
  private double scale = 0.0;
  private double mean = 0.0;
  private double secondCentralMoment = 0.0;
  private double thirdCentralMoment = 0.0;

  @Override
  public void validate(UDFParameterValidator validator) throws Exception {
    validator
        .validateInputSeriesNumber(1)
        .validateInputSeriesDataType(0, Type.INT32, Type.INT64, Type.FLOAT, Type.DOUBLE);
  }

  @Override
  public void beforeStart(UDFParameters parameters, UDTFConfigurations configurations)
      throws Exception {
    configurations.setAccessStrategy(new RowByRowAccessStrategy()).setOutputDataType(Type.DOUBLE);
    count = 0;
    scale = 0.0;
    mean = 0.0;
    secondCentralMoment = 0.0;
    thirdCentralMoment = 0.0;
  }

  @Override
  public void transform(Row row, PointCollector collector) throws Exception {
    if (row.isNull(0)) {
      return;
    }
    double value = Util.getValueAsDouble(row);
    if (Double.isFinite(value)) {
      double magnitude = Math.abs(value);
      if (magnitude > scale) {
        double rescaleRatio = scale == 0.0 ? 0.0 : scale / magnitude;
        mean *= rescaleRatio;
        secondCentralMoment *= rescaleRatio * rescaleRatio;
        thirdCentralMoment *= rescaleRatio * rescaleRatio * rescaleRatio;
        scale = magnitude;
      }

      double scaledValue = scale == 0.0 ? 0.0 : value / scale;
      long nextCount = count + 1;
      double delta = scaledValue - mean;
      double deltaByCount = delta / nextCount;
      double secondOrderTerm = delta * deltaByCount * count;
      thirdCentralMoment +=
          secondOrderTerm * deltaByCount * (nextCount - 2) - 3 * deltaByCount * secondCentralMoment;
      secondCentralMoment += secondOrderTerm;
      mean += deltaByCount;
      count = nextCount;
    }
  }

  @Override
  public void terminate(PointCollector collector) throws Exception {
    if (count == 0) {
      return;
    }
    double variance = secondCentralMoment / count;
    if (!Double.isFinite(variance) || variance <= 0) {
      return;
    }
    double skew = (thirdCentralMoment / count) / Math.pow(variance, 1.5);
    if (Double.isFinite(skew)) {
      collector.putDouble(0, skew);
    }
  }
}
