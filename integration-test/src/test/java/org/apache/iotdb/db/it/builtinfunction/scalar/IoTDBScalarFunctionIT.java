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

package org.apache.iotdb.db.it.builtinfunction.scalar;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static org.apache.iotdb.db.it.utils.TestUtils.assertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.prepareData;
import static org.apache.iotdb.db.it.utils.TestUtils.resultSetEqualTest;
import static org.apache.iotdb.itbase.constant.TestConstant.TIMESTAMP_STR;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBScalarFunctionIT extends IoTDBCastFunctionTestBase {
  private static final String[] SQLs =
      new String[] {
        "CREATE DATABASE root.replace",
        "CREATE TIMESERIES root.replace.s1 WITH DATATYPE=TEXT, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s2 WITH DATATYPE=INT32, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s3 WITH DATATYPE=INT64, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s6 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s7 WITH DATATYPE=DATE, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s8 WITH DATATYPE=TIMESTAMP, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s9 WITH DATATYPE=STRING, ENCODING=PLAIN",
        "CREATE TIMESERIES root.replace.s10 WITH DATATYPE=BLOB, ENCODING=PLAIN",
        "INSERT INTO root.replace(timestamp,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'61626364')",
        "INSERT INTO root.replace(timestamp,s1) values(2, 'test\\\\')",
        "INSERT INTO root.replace(timestamp,s1) values(3, 'abcd\\\\')",
        "INSERT INTO root.replace(timestamp,s9) values(2, 'test\\\\')",
        "INSERT INTO root.replace(timestamp,s9) values(3, 'abcd\\\\')",
        "flush"
      };

  private static final String[] SUBSTRING_SQLS =
      new String[] {
        "CREATE DATABASE root.substring",
        "CREATE TIMESERIES root.substring.s1 WITH DATATYPE=TEXT, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s2 WITH DATATYPE=INT32, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s3 WITH DATATYPE=INT64, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s6 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s7 WITH DATATYPE=DATE, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s8 WITH DATATYPE=TIMESTAMP, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s9 WITH DATATYPE=STRING, ENCODING=PLAIN",
        "CREATE TIMESERIES root.substring.s10 WITH DATATYPE=BLOB, ENCODING=PLAIN",
        "INSERT INTO root.substring(timestamp,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'61626364')",
        "INSERT INTO root.substring(timestamp,s1) values(2, 'test')",
        "INSERT INTO root.substring(timestamp,s1) values(3, 'abcdefg')",
        "INSERT INTO root.substring(timestamp,s9) values(2, 'test')",
        "INSERT INTO root.substring(timestamp,s9) values(3, 'abcdefg')",
        "flush"
      };

  @BeforeClass
  public static void setUpStringFunctionData() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    IoTDBCastFunctionTestBase.prepareCastFunctionTestData();
    prepareData(SQLs);
    prepareData(SUBSTRING_SQLS);
  }

  // REPLACE handles substring and backslash replacement for TEXT and STRING columns.
  @Test
  public void testNewTransformer() {
    String[] expectedHeader =
        new String[] {
          TIMESTAMP_STR,
          "REPLACE(root.replace.s1, 'ab', 'AB')",
          "REPLACE(root.replace.s1, '\\', 'a')"
        };
    String[] retArray =
        new String[] {
          "1,ABcd,abcd,", "2,test\\\\,testaa,", "3,ABcd\\\\,abcdaa,",
        };
    resultSetEqualTest(
        "select REPLACE(s1, 'ab', 'AB'), REPLACE(s1, '\\', 'a') from root.replace",
        expectedHeader,
        retArray);

    String[] expectedHeader2 =
        new String[] {
          TIMESTAMP_STR,
          "REPLACE(root.replace.s9, 'ab', 'AB')",
          "REPLACE(root.replace.s9, '\\', 'a')"
        };
    String[] retArray2 =
        new String[] {
          "1,ABcd,abcd,", "2,test\\\\,testaa,", "3,ABcd\\\\,abcdaa,",
        };
    resultSetEqualTest(
        "select REPLACE(s9, 'ab', 'AB'), REPLACE(s9, '\\', 'a') from root.replace",
        expectedHeader2,
        retArray2);
  }

  // The legacy transformer retains REPLACE behavior when composed with a UDF.
  @Test
  public void testOldTransformer() {
    String[] expectedHeader =
        new String[] {
          TIMESTAMP_STR,
          "constvalue(root.replace.s1)",
          "REPLACE(root.replace.s1, 'ab', 'AB')",
          "REPLACE(root.replace.s1, '\\', 'a')"
        };
    String[] retArray =
        new String[] {
          "1,1,ABcd,abcd,", "2,1,test\\\\,testaa,", "3,1,ABcd\\\\,abcdaa,",
        };
    resultSetEqualTest(
        "select constvalue(s1),REPLACE(s1, 'ab', 'AB'), REPLACE(s1, '\\', 'a') from root.replace",
        expectedHeader,
        retArray);
  }

  // REPLACE rejects calls that omit the replacement argument.
  @Test
  public void testWithoutFromOrTo() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("select REPLACE(s1, 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail();
    }
  }

  // REPLACE rejects measurement types that do not contain strings.
  @Test
  public void testWrongInputType() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("select REPLACE(s2, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s3, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s4, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s5, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s6, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s7, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s8, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

      try {
        statement.execute("select REPLACE(s10, 'a', 'b') from root.replace");
        fail();
      } catch (Exception ignored) {
      }

    } catch (SQLException e) {
      e.printStackTrace();
      fail();
    }
  }

  // SUBSTRING supports start/length forms, SQL FROM/FOR syntax and starts beyond the input.
  @Test
  public void testSubstringNewTransformer() {
    resultSetEqualTest(
        "select s1,SUBSTRING(s1,1),SUBSTRING(s1,1,3),SUBSTRING(s1 from 1),SUBSTRING(s1 from 1 for 3) from root.substring",
        new String[] {
          "Time,root.substring.s1,SUBSTRING(root.substring.s1,1),SUBSTRING(root.substring.s1,1,3),SUBSTRING(root.substring.s1 FROM 1),SUBSTRING(root.substring.s1 FROM 1 FOR 3)"
        },
        new String[] {
          "1,abcd,abcd,abc,abcd,abc,",
          "2,test,test,tes,test,tes,",
          "3,abcdefg,abcdefg,abc,abcdefg,abc,"
        });

    resultSetEqualTest(
        "select s1,SUBSTRING(s1,11),SUBSTRING(s1,11,13),SUBSTRING(s1 from 11),SUBSTRING(s1 from 11 for 13) from root.substring",
        new String[] {
          "Time,root.substring.s1,SUBSTRING(root.substring.s1,11),SUBSTRING(root.substring.s1,11,13),SUBSTRING(root.substring.s1 FROM 11),SUBSTRING(root.substring.s1 FROM 11 FOR 13)"
        },
        new String[] {"1,abcd,,,,,", "2,test,,,,,", "3,abcdefg,,,,,"});

    resultSetEqualTest(
        "select s9,SUBSTRING(s9,1),SUBSTRING(s9,1,3),SUBSTRING(s9 from 1),SUBSTRING(s9 from 1 for 3) from root.substring",
        new String[] {
          "Time,root.substring.s9,SUBSTRING(root.substring.s9,1),SUBSTRING(root.substring.s9,1,3),SUBSTRING(root.substring.s9 FROM 1),SUBSTRING(root.substring.s9 FROM 1 FOR 3)"
        },
        new String[] {
          "1,abcd,abcd,abc,abcd,abc,",
          "2,test,test,tes,test,tes,",
          "3,abcdefg,abcdefg,abc,abcdefg,abc,"
        });
  }

  // The legacy SUBSTRING transformer composes with change_points and preserves empty suffixes.
  @Test
  public void testSubstringOldTransformer() {
    resultSetEqualTest(
        "select s1,change_points(s1),SUBSTRING(s1,1),SUBSTRING(s1,1,3),SUBSTRING(s1 from 1),SUBSTRING(s1 from 1 for 3) from root.substring",
        new String[] {
          "Time,root.substring.s1,change_points(root.substring.s1),SUBSTRING(root.substring.s1,1),SUBSTRING(root.substring.s1,1,3),SUBSTRING(root.substring.s1 FROM 1),SUBSTRING(root.substring.s1 FROM 1 FOR 3)"
        },
        new String[] {
          "1,abcd,abcd,abcd,abc,abcd,abc,",
          "2,test,test,test,tes,test,tes,",
          "3,abcdefg,abcdefg,abcdefg,abc,abcdefg,abc,"
        });

    resultSetEqualTest(
        "select s1,change_points(s1),SUBSTRING(s1,11),SUBSTRING(s1,11,13),SUBSTRING(s1 from 11),SUBSTRING(s1 from 11 for 13) from root.substring",
        new String[] {
          "Time,root.substring.s1,change_points(root.substring.s1),SUBSTRING(root.substring.s1,11),SUBSTRING(root.substring.s1,11,13),SUBSTRING(root.substring.s1 FROM 11),SUBSTRING(root.substring.s1 FROM 11 FOR 13)"
        },
        new String[] {"1,abcd,abcd,,,,,", "2,test,test,,,,,", "3,abcdefg,abcdefg,,,,,"});

    resultSetEqualTest(
        "select s9,change_points(s1),SUBSTRING(s9,1),SUBSTRING(s9,1,3),SUBSTRING(s9 from 1),SUBSTRING(s9 from 1 for 3) from root.substring",
        new String[] {
          "Time,root.substring.s9,change_points(root.substring.s1),SUBSTRING(root.substring.s9,1),SUBSTRING(root.substring.s9,1,3),SUBSTRING(root.substring.s9 FROM 1),SUBSTRING(root.substring.s9 FROM 1 FOR 3)"
        },
        new String[] {
          "1,abcd,abcd,abcd,abc,abcd,abc,",
          "2,test,test,test,tes,test,tes,",
          "3,abcdefg,abcdefg,abcdefg,abc,abcdefg,abc,"
        });
  }

  // SUBSTRING rejects missing arguments, unsupported types, noninteger bounds and negative offsets.
  @Test
  public void testSubstringInvalidArguments() {
    String semanticError = TSStatusCode.SEMANTIC_ERROR.getStatusCode() + ": ";
    String invalidInteger =
        semanticError
            + "Argument exception,the scalar function [SUBSTRING] needs at least one argument,it must be a signed integer";
    String invalidPosition =
        semanticError
            + "Argument exception,the scalar function [SUBSTRING] beginPosition and length must be greater than 0";
    assertTestFail("select s1,SUBSTRING(s1) from root.substring", invalidInteger);
    assertTestFail(
        "select SUBSTRING(s2,1,1) from root.substring",
        semanticError + "Unsupported data type INT32 for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s3,1,1) from root.substring",
        semanticError + "Unsupported data type INT64 for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s4,1,1) from root.substring",
        semanticError + "Unsupported data type FLOAT for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s5,1,1) from root.substring",
        semanticError + "Unsupported data type DOUBLE for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s6,1,1) from root.substring",
        semanticError + "Unsupported data type BOOLEAN for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s7,1,1) from root.substring",
        semanticError + "Unsupported data type DATE for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s8,1,1) from root.substring",
        semanticError + "Unsupported data type TIMESTAMP for function SUBSTRING.");
    assertTestFail(
        "select SUBSTRING(s10,1,1) from root.substring",
        semanticError + "Unsupported data type BLOB for function SUBSTRING.");
    assertTestFail("select SUBSTRING(s1,1.0,1) from root.substring", invalidInteger);
    assertTestFail("select SUBSTRING(s1,1.0,1.1) from root.substring", invalidInteger);
    assertTestFail("select SUBSTRING(s1,1,-10) from root.substring", invalidPosition);
    assertTestFail("select SUBSTRING(s1,-1,10) from root.substring", invalidPosition);
    assertTestFail("select SUBSTRING(s1 from -1 for 10) from root.substring", invalidPosition);
    assertTestFail(
        "select SUBSTRING(s1,'start'='1','to'='2') from root.substring",
        semanticError
            + "Syntax error,please check that the parameters of the function are correct");
  }
}
