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

package org.apache.iotdb.relational.it.db.it.udf;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.library.table.AnomalyFunctions;
import org.apache.iotdb.library.table.LearningFunctions;
import org.apache.iotdb.library.table.ProfileFunctions;
import org.apache.iotdb.library.table.RegexFunctions;
import org.apache.iotdb.library.table.RepairFunctions;
import org.apache.iotdb.library.table.SequenceFunctions;
import org.apache.iotdb.library.table.SeriesAggregates;
import org.apache.iotdb.library.table.SignalFunctions;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.apache.iotdb.db.it.utils.TestUtils.tableAssertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBLibraryUdfTableIT {
  private static final String DB = "table_udf_library";
  private static final String POINTS = "(SELECT time, device_id, x FROM signal WHERE time<=4000)";
  private static final String PAIRS = "(SELECT time, device_id, x, y FROM signal WHERE time<=4000)";
  private static final String SERIES = "(SELECT time, device_id, x FROM signal)";
  private static final String ORDER = " PARTITION BY device_id ORDER BY time";

  @BeforeClass
  public static void start() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    try (Connection c = EnvFactory.getEnv().getTableConnection();
        Statement s = c.createStatement()) {
      s.execute("CREATE DATABASE " + DB);
      s.execute("USE " + DB);
      s.execute(
          "CREATE TABLE signal (device_id STRING TAG, x DOUBLE FIELD, y INT32 FIELD, s STRING FIELD)");
      s.execute(
          "INSERT INTO signal(time,device_id,x,y,s) VALUES (1000,'d1',1,2,'pump_01'),(2000,'d1',2,4,'pump_02'),(3000,'d1',3,3,'pump_03'),(4000,'d1',10,1,'pump_04'),(5000,'d1',1,2,'pump_05'),(6000,'d1',2,4,'pump_06'),(7000,'d1',3,3,'pump_07'),(8000,'d1',10,1,'pump_08'),(9000,'d1',1,2,'pump_09'),(10000,'d1',2,4,'pump_10'),(11000,'d1',3,3,'pump_11'),(12000,'d1',10,1,'pump_12')");
      s.execute(
          "CREATE TABLE spectrum (device_id STRING TAG, idx INT64 FIELD, re DOUBLE FIELD, im DOUBLE FIELD)");
      s.execute(
          "INSERT INTO spectrum(time,device_id,idx,re,im) VALUES (1,'d1',0,16,0),(2,'d1',1,-2,8),(3,'d1',2,-8,0),(4,'d1',3,-2,-8)");
      s.execute(
          "CREATE TABLE samples(device_id STRING TAG, x DOUBLE FIELD, y INT32 FIELD, s STRING FIELD)");
      s.execute(
          "INSERT INTO samples(time,device_id,x,y,s) VALUES (0,'a',1,1,'a_b_c'),(1000,'a',NULL,1,NULL),(2000,'a',3,3,'d'),(3000,'a',4,3,'3'),(5000,'a',6,2,'5'),(0,'b',2,2,'x_y'),(1000,'b',2,1,'x_y_'),(2000,'b',2,2,'x__y')");
      s.execute(
          "CREATE TABLE ramps (device_id STRING TAG, f FLOAT FIELD, d DOUBLE FIELD, plateau DOUBLE FIELD)");
      for (int i = 0; i < 20; i++) {
        double delta = i / 10.0;
        double plateau = Math.min(i, 12) / 10.0;
        s.execute(
            "INSERT INTO ramps(time,device_id,f,d,plateau) VALUES ("
                + (1000L * i)
                + ",'a',"
                + delta
                + ","
                + delta
                + ","
                + plateau
                + "),("
                + (1000L * i)
                + ",'b',"
                + (20 + delta)
                + ","
                + (20 + delta)
                + ","
                + plateau
                + ")");
      }
      s.execute("FLUSH");
      register(s, "regexmatch", RegexFunctions.Match.class);
      register(s, "regexsplit", RegexFunctions.Split.class);
      register(s, "regexreplace", RegexFunctions.Replace.class);
      register(s, "completeness", SeriesAggregates.Completeness.class);
      register(s, "consistency", SeriesAggregates.Consistency.class);
      register(s, "timeliness", SeriesAggregates.Timeliness.class);
      register(s, "validity", SeriesAggregates.Validity.class);
      register(s, "dtw", SeriesAggregates.Dtw.class);
      register(s, "period", SeriesAggregates.Period.class);
      register(s, "histogram", ProfileFunctions.Histogram.class);
      register(s, "zscore", ProfileFunctions.ZScore.class);
      register(s, "acf", ProfileFunctions.Acf.class);
      register(s, "pacf", ProfileFunctions.Pacf.class);
      register(s, "qlb", ProfileFunctions.Qlb.class);
      register(s, "spline", ProfileFunctions.Spline.class);
      register(s, "segment", ProfileFunctions.Segments.class);
      register(s, "re_sample", SequenceFunctions.Resample.class);
      register(s, "consecutivesequences", SequenceFunctions.ConsecutiveSequences.class);
      register(s, "consecutivewindows", SequenceFunctions.ConsecutiveWindows.class);
      register(s, "ptnsym", SequenceFunctions.PtnSym.class);
      register(s, "iqr", AnomalyFunctions.Iqr.class);
      register(s, "ksigma", AnomalyFunctions.KSigma.class);
      register(s, "lof", AnomalyFunctions.Lof.class);
      register(s, "twosidedfilter", AnomalyFunctions.TwoSidedFilter.class);
      register(s, "outlier", AnomalyFunctions.Outlier.class);
      register(s, "missdetect", AnomalyFunctions.MissDetect.class);
      register(s, "timestamprepair", RepairFunctions.Timestamps.class);
      register(s, "valuerepair", RepairFunctions.Values.class);
      register(s, "conv", SignalFunctions.Conv.class);
      register(s, "deconv", SignalFunctions.Deconv.class);
      register(s, "dwt", SignalFunctions.Dwt.class);
      register(s, "idwt", SignalFunctions.Idwt.class);
      register(s, "ifft", SignalFunctions.Ifft.class);
      register(s, "envelope", SignalFunctions.Envelope.class);
      register(s, "ar", LearningFunctions.Ar.class);
      register(s, "cluster", LearningFunctions.Cluster.class);
    }
  }

  private static void register(Statement s, String name, Class<?> type) throws SQLException {
    s.execute("CREATE FUNCTION \"" + name + "\" AS '" + type.getName() + "'");
  }

  @AfterClass
  public static void stop() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void regex() {
    tableResultSetEqualTest(
        "SELECT regexmatch(s,'([0-9]+)',1) AS digits, regexsplit(s,'_') AS parts, regexsplit(s,'_',1) AS suffix, regexreplace(s,'([0-9]+)','id$1') AS replaced FROM signal ORDER BY time LIMIT 1",
        new String[] {"digits", "parts", "suffix", "replaced"},
        new String[] {"01,2,01,pump_id01,"},
        DB);
    tableResultSetEqualTest(
        "SELECT regexmatch(s,'[0-9]+') AS digits, regexsplit(s,'_',2) AS part, regexreplace(s,'[a-z]','X',1,0,true) AS replaced FROM samples WHERE device_id='a' ORDER BY time LIMIT 2",
        new String[] {"digits", "part", "replaced"},
        new String[] {"null,c,a_b_X,", "null,null,null,"},
        DB);
  }

  @Test
  public void aggregate() {
    tableResultSetEqualTest(
        "SELECT device_id, completeness(time,x,true) AS c, consistency(time,x) AS r, timeliness(time,x) AS t, validity(time,x) AS v, dtw(time,x,y) AS d, \"period\"(time,x) AS p FROM signal GROUP BY device_id",
        new String[] {"device_id", "c", "r", "t", "v", "d", "p"},
        new String[] {"d1,1.0,1.0,1.0,0.6875,27.0,4,"},
        DB);
    tableResultSetEqualTest(
        "SELECT device_id, dtw(time,x,y) AS d, validity(time,x) AS v FROM samples GROUP BY device_id ORDER BY device_id",
        new String[] {"device_id", "d", "v"},
        new String[] {"a,5.0,null,", "b,1.0,null,"},
        DB);
  }

  private void check(String name, String input, String options, double... expected)
      throws SQLException {
    String query =
        "SELECT * FROM \""
            + name
            + "\"(DATA => "
            + input
            + ORDER
            + options
            + ") ORDER BY device_id,1";
    try (Connection c = EnvFactory.getEnv().getTableConnection();
        Statement s = c.createStatement()) {
      s.execute("USE " + DB);
      try (ResultSet r = s.executeQuery(query)) {
        assertEquals(name, "qlb".equals(name) ? 4 : 3, r.getMetaData().getColumnCount());
        for (double v : expected) {
          assertTrue(name, r.next());
          assertEquals(name, "d1", r.getString("device_id"));
          assertEquals(name, v, r.getDouble(2), 1e-7);
          assertFalse(name, r.wasNull());
        }
        assertFalse(name, r.next());
      }
    }
  }

  @Test
  public void profiles() throws SQLException {
    check("histogram", POINTS, ", \"COUNT\"=>4, \"MIN\"=>0.0, \"MAX\"=>12.0", 2, 1, 0, 1);
    check("zscore", POINTS, "", -0.848528137, -0.565685425, -0.282842712, 1.697056275);
    check("acf", POINTS, "", 10, 11.5, 38.0 / 3, 28.5, 38.0 / 3, 11.5, 10);
    check("pacf", POINTS, ", \"LAG\"=>2", 1, 0.04, -227.0 / 1248);
    check("qlb", POINTS, ", \"LAG\"=>2", 0.04, -0.18);
    check("segment", POINTS, "", 1, 3);
    check("spline", SERIES, ", POINTS=>5", 1, 8.8125, 2.5, 1.25, 10);
    check("re_sample", POINTS, ", \"EVERY\"=>2000", 1.5, 6.5);
    check("consecutivesequences", POINTS, "", 4);
    check("consecutivewindows", POINTS, ", GAP=>1000, \"LENGTH\"=>2000", 3, 3);
    check("ptnsym", POINTS, ", WINDOW_SIZE=>3", 4, 64);
  }

  @Test
  public void anomalyAndRepair() throws SQLException {
    check("ksigma", POINTS, ", WINDOW_SIZE=>3, K=>1.0", 10);
    check("iqr", POINTS, "", 10);
    check("lof", PAIRS, ", K=>2", 1, 1, 1, 3.5383793770642504);
    check("twosidedfilter", POINTS, ", LEN=>2", 2, 3);
    check("outlier", POINTS, ", W=>3,S=>1,R=>1.0,K=>3", 1, 3);
    check(
        "timestamprepair", SERIES, ", INTERVAL_SIZE=>1000", 1, 2, 3, 10, 1, 2, 3, 10, 1, 2, 3, 10);
    check(
        "valuerepair",
        SERIES,
        ", MIN_SPEED=>-0.01,MAX_SPEED=>0.01",
        1,
        2,
        3,
        10,
        1,
        2,
        3,
        10,
        1,
        2,
        3,
        10);
    tableResultSetEqualTest(
        "SELECT count(*) AS n, count_if(is_missing) AS m FROM missdetect(DATA=>"
            + SERIES
            + ORDER
            + ")",
        new String[] {"n", "m"},
        new String[] {"12,0,"},
        DB);
  }

  @Test
  public void signalAndLearning() throws SQLException {
    check("conv", PAIRS, "", 2, 8, 17, 39, 51, 33, 10);
    check("deconv", PAIRS, "", 10);
    check("ar", SERIES, ", P=>2", -13.0 / 48, -17.0 / 48);
    check("cluster", SERIES, ", L=>3,K=>2,NORM=>false", 0, 1, 0, 0);
    check("envelope", POINTS, ", FREQUENCY=>100.0", 5.352262306, 1.965714464);
    check(
        "idwt",
        "(SELECT time,device_id,value FROM dwt(DATA=>" + POINTS + ORDER + ",LAYER=>2))",
        ",LAYER=>2",
        1,
        2,
        3,
        10);
    tableResultSetEqualTest(
        "SELECT value FROM ifft(DATA=>(SELECT idx,re,im FROM spectrum) ORDER BY idx) ORDER BY time",
        new String[] {"value"},
        new String[] {"1.0,", "2.0,", "3.0,", "10.0,"},
        DB);
  }

  @Test
  public void partitionsAndNulls() {
    tableResultSetEqualTest(
        "SELECT * FROM histogram(DATA=>(SELECT time,device_id,x FROM samples)"
            + ORDER
            + ",\"COUNT\"=>2,\"MIN\"=>0.0,\"MAX\"=>6.0) ORDER BY device_id,bucket",
        new String[] {"bucket", "frequency", "device_id"},
        new String[] {"0,1,a,", "1,3,a,", "0,3,b,", "1,0,b,"},
        DB);
    tableResultSetEqualTest(
        "SELECT device_id,point_count FROM consecutivesequences(DATA=>(SELECT time,device_id,x,s FROM samples)"
            + ORDER
            + ") ORDER BY device_id,time",
        new String[] {"device_id", "point_count"},
        new String[] {"a,2,", "b,3,"},
        DB);
    tableResultSetEqualTest(
        "SELECT value FROM re_sample(DATA=>(SELECT time,x FROM samples WHERE device_id='a') ORDER BY time,\"EVERY\"=>1000,INTERP=>'linear') ORDER BY time",
        new String[] {"value"},
        new String[] {"1.0,", "2.0,", "3.0,", "4.0,", "5.0,", "6.0,"},
        DB);
  }

  @Test
  public void keepValidPartitionsAndRealSampleTimes() {
    tableResultSetEqualTest(
        "SELECT device_id,count(*) AS n FROM spline(DATA=>(SELECT time,device_id,y FROM samples)"
            + ORDER
            + ",POINTS=>3) GROUP BY device_id ORDER BY device_id",
        new String[] {"device_id", "n"},
        new String[] {"a,3,"},
        DB);
    tableResultSetEqualTest(
        "SELECT centroid_id, count(*) AS n FROM \"cluster\"(DATA=>(SELECT time,device_id,x FROM samples)"
            + ORDER
            + ",L=>2,K=>2,OUTPUT=>'centroid') GROUP BY centroid_id ORDER BY centroid_id",
        new String[] {"centroid_id", "n"},
        new String[] {"0,2,", "1,2,"},
        DB);
    tableResultSetEqualTest(
        "SELECT device_id,coefficient FROM ar(DATA=>(SELECT time,device_id,x FROM samples)"
            + ORDER
            + ") ORDER BY device_id,1",
        new String[] {"device_id", "coefficient"},
        new String[] {"a,0.17307692307692307,"},
        DB);
    tableResultSetEqualTest(
        "SELECT value FROM re_sample(DATA=>(SELECT time,x FROM signal WHERE time<=3000) ORDER BY time,\"EVERY\"=>400,INTERP=>'linear') ORDER BY time",
        new String[] {"value"},
        new String[] {"1.0,", "1.4,", "1.8,", "2.2,", "2.6,", "3.0,"},
        DB);
  }

  @Test
  public void waveletsOnlySkipUnsuitableDevices() {
    for (String function : new String[] {"dwt", "idwt"}) {
      String query = "SELECT device_id,count(value) AS n FROM " + function + "(DATA=>";
      String group = " GROUP BY device_id ORDER BY device_id";
      // After dropping NULLs, device a has four samples and b has three.
      tableResultSetEqualTest(
          query + "(SELECT time,device_id,x FROM samples)" + ORDER + ")" + group,
          new String[] {"device_id", "n"},
          new String[] {"a,4,"},
          DB);
      // Both lengths are powers of two, but only device b has enough samples for three levels.
      tableResultSetEqualTest(
          query
              + "(SELECT time,device_id,d FROM ramps WHERE time<4000 OR (device_id='b' AND time<8000))"
              + ORDER
              + ",LAYER=>3)"
              + group,
          new String[] {"device_id", "n"},
          new String[] {"b,8,"},
          DB);
    }
  }

  @Test
  public void decimalRampsKeepInputPrecisionAcrossDevices() throws SQLException {
    tableResultSetEqualTest(
        "SELECT device_id,validity(time,f) AS vf, validity(time,d) AS vd FROM ramps GROUP BY device_id ORDER BY device_id",
        new String[] {"device_id", "vf", "vd"},
        new String[] {"a,1.0,1.0,", "b,1.0,1.0,"},
        DB);
    try (Connection c = EnvFactory.getEnv().getTableConnection();
        Statement s = c.createStatement()) {
      s.execute("USE " + DB);
      for (String method : new String[] {"screen", "lsgreedy"}) {
        for (String column : new String[] {"f", "d"}) {
          String sql =
              "SELECT device_id,value FROM valuerepair(DATA=>(SELECT time,device_id,"
                  + column
                  + " FROM ramps)"
                  + ORDER
                  + ",METHOD=>'"
                  + method
                  + "') ORDER BY device_id,time";
          try (ResultSet rs = s.executeQuery(sql)) {
            for (int i = 0; i < 40; i++) {
              assertTrue(sql, rs.next());
              assertEquals(i < 20 ? "a" : "b", rs.getString(1));
              double expected = (i < 20 ? 0 : 20) + (i % 20) / 10.0;
              assertEquals(
                  sql,
                  "f".equals(column) ? (double) (float) expected : expected,
                  rs.getDouble(2),
                  0.0);
              assertFalse(rs.wasNull());
            }
            assertFalse(rs.next());
          }
        }
      }
    }
    tableAssertTestFail(
        "SELECT * FROM valuerepair(DATA=>(SELECT time,device_id,plateau FROM ramps)"
            + ORDER
            + ",METHOD=>'lsgreedy')",
        "301: valuerepair needs explicit SIGMA when the MAD of speed changes is within rounding error.",
        DB);
  }

  @Test
  public void oneSidedSpeedLimitsKeepFloatReadings() throws SQLException {
    for (int start : new int[] {1000, 100000}) {
      String ramp =
          "(SELECT time,device_id,CAST("
              + start
              + ".0 + (CAST(time AS INT64) - 1000) / 10000.0 AS FLOAT) AS v FROM signal WHERE time <= 10000)";
      double[] expected = new double[10];
      for (int i = 0; i < expected.length; i++) {
        expected[i] = (float) (start + i / 10.0);
      }
      check("valuerepair", ramp, ", MIN_SPEED => 0.0", expected);
      check("valuerepair", ramp, ", MAX_SPEED => 0.001", expected);
    }
  }

  @Test
  public void validation() {
    tableAssertTestFail(
        "select * from valuerepair(DATA=>(SELECT time,x from signal) ORDER BY time)",
        "301: valuerepair needs explicit MIN_SPEED and MAX_SPEED when speeds vary but their MAD is within rounding error.",
        DB);
    tableAssertTestFail(
        "select * from conv(data => (select time,x from signal) order by time)",
        "701: Function conv requires exactly 2 value columns, but got 1.",
        DB);
    tableAssertTestFail(
        "select * from re_sample(data => (select time,x from signal) order by time, \"EVERY\"=>0)",
        "701: Invalid EVERY value for re_sample.",
        DB);
    tableAssertTestFail(
        "select * from zscore(data => (select time,x from signal) order by time desc)",
        "701: The ORDER BY clause of the DATA argument must be in ascending order.",
        DB);
  }
}
