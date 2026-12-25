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

package org.apache.iotdb.library.table;

import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;

import org.apache.tsfile.block.column.Column;
import org.junit.Test;

import java.util.List;
import java.util.Map;

import static org.apache.iotdb.library.table.TableUdfTestSupport.keys;
import static org.apache.iotdb.library.table.TableUdfTestSupport.run;
import static org.apache.iotdb.library.table.TableUdfTestSupport.series;
import static org.apache.iotdb.library.table.TableUdfTestSupport.values;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class SignalFunctionsTest {
  private static final String RESULT = "RESULT";
  private static final String LAYER = "LAYER";
  private static final String METHOD = "METHOD";

  @Test
  public void unequalLengthConvolutionAndPolynomialDivision() {
    Object[][] rows = {{1L, 1.0, 3.0}, {2L, null, 4.0}, {3L, 2.0, null}};
    Column[] product = run(new SignalFunctions.Conv(), rows);
    keys(product[0], 0, 1, 2);
    values(product[1], 3, 10, 8);
    Object[][] division = {{1L, 3.0, 3.0}, {2L, 10.0, 4.0}, {3L, 8.0, null}};
    SignalFunctions.Deconv fn = new SignalFunctions.Deconv();
    values(run(fn, division)[1], 1, 2);
    values(run(fn, division, Map.of(RESULT, "remainder"))[1], 0, 0, 0);
    Object[][] longer = {{1L, 4.0, 1.0}, {2L, null, 2.0}};
    values(run(fn, longer)[1], 0);
    values(run(fn, longer, Map.of(RESULT, "remainder"))[1], 4);
    assertEquals(0, run(fn, new Object[][] {{1L, 1, 0}})[0].getPositionCount());
    assertEquals(0, run(fn, new Object[][] {{1L, null, 2.0}})[0].getPositionCount());
  }

  @Test
  public void multilevelWaveletReconstructsOriginalSignal() {
    double[] samples = {1, 2, 3, 10, 1, 2, 3, 10};
    for (String method : List.of("haar", "db4")) {
      Map<String, Object> options = Map.of(METHOD, method, LAYER, 2);
      Column[] coefficients = run(new SignalFunctions.Dwt(), series(samples), options);
      Object[][] inverse = new Object[samples.length][];
      for (int i = 0; i < samples.length; i++) {
        inverse[i] = new Object[] {coefficients[0].getLong(i), coefficients[1].getDouble(i)};
      }
      values(run(new SignalFunctions.Idwt(), inverse, options)[1], samples);
    }
  }

  @Test
  public void customWaveletAndShapeValidation() {
    SignalFunctions.Dwt fn = new SignalFunctions.Dwt();
    Object[][] samples = series(1, 2, 3, 10);
    double scale = 1 / Math.sqrt(2);
    values(
        run(fn, samples, Map.of("COEF", scale + "," + scale))[1],
        3 * scale,
        13 * scale,
        -scale,
        -7 * scale);
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, samples, Map.of(LAYER, 0)));
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, samples, Map.of(LAYER, 17)));
    assertThrows(
        UDFArgumentNotValidException.class, () -> run(fn, samples, Map.of("COEF", "1,2,3")));
  }

  @Test
  public void waveletsSkipPartitionsThatCannotSupportTheTransform() {
    for (SeriesTableFunction fn : List.of(new SignalFunctions.Dwt(), new SignalFunctions.Idwt())) {
      assertEquals(0, run(fn, series(1, 2, 3))[0].getPositionCount());
      assertEquals(0, run(fn, series(1, 2, 3, 4), Map.of(LAYER, 3))[0].getPositionCount());
      assertEquals(
          0, run(fn, series(1, 2, 3, 4), Map.of(METHOD, "db4", LAYER, 2))[0].getPositionCount());
      assertEquals(0, run(fn, series(new double[63]))[0].getPositionCount());
      assertEquals(64, run(fn, series(new double[64]), Map.of(LAYER, 6))[0].getPositionCount());
    }
  }

  @Test
  public void inverseFftFillsMissingMirrorsAndPreservesExplicitBins() {
    SignalFunctions.Ifft fn = new SignalFunctions.Ifft();
    Object[][] sparse = {{0L, 16, 0}, {1L, -2, 8}, {2L, -8, 0}};
    Column[] output = run(fn, sparse, Map.of("N", 4, "START_TIME", 10L, "STEP", 2L));
    keys(output[0], 10, 12, 14, 16);
    values(output[1], 1, 2, 3, 10);
    Object[][] full = {{0L, 16, 0}, {1L, -2, 8}, {2L, -8, 0}, {3L, -2, -8}};
    values(run(fn, full)[1], 1, 2, 3, 10);
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, sparse, Map.of("N", 2)));
  }

  @Test
  public void envelopeResolvesFrequenciesAndAmplitudes() {
    SignalFunctions.Envelope fn = new SignalFunctions.Envelope();
    Object[][] rows = series(1, 2, 3, 10);
    Column[] result = run(fn, rows, Map.of("FREQUENCY", 100.0, "AMPLIFICATION", 2));
    values(result[0], 0, 50);
    values(result[1], 5.352262306, 1.965714464);
    Column[] inferred = run(fn, rows);
    values(inferred[0], 0, 0.25);
    assertEquals(0, run(fn, series(1))[0].getPositionCount());
  }
}
