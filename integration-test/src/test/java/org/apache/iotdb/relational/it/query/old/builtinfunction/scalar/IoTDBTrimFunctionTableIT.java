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

package org.apache.iotdb.relational.it.query.old.builtinfunction.scalar;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import static org.apache.iotdb.db.it.utils.TestUtils.prepareTableData;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBTrimFunctionTableIT {

  private static final String DATABASE_NAME = "db";

  // U+3000 (full-width space) is E3 80 80 in UTF-8. Its bytes also occur in '一' (E4 B8 80) and
  // '「' (E3 80 8C), and 'é' (C3 A9) shares its first byte with 'è' (C3 A8).
  private static final String[] SQLs =
      new String[] {
        "CREATE DATABASE " + DATABASE_NAME,
        "USE " + DATABASE_NAME,
        "CREATE TABLE trim_table(device_id STRING TAG, s STRING FIELD, t TEXT FIELD, c STRING FIELD)",
        "INSERT INTO trim_table(time, device_id, s, t, c) VALUES (1, 'd1', '第一', '第一', '　')",
        "INSERT INTO trim_table(time, device_id, s, t, c) VALUES (2, 'd1', '「A」', '「A」', '　')",
        "INSERT INTO trim_table(time, device_id, s, t, c) VALUES (3, 'd1', '一　', '一　', '　')",
        "INSERT INTO trim_table(time, device_id, s, t, c) VALUES (4, 'd1', 'è', 'è', 'é')",
      };

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    prepareTableData(SQLs);
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testMultiByteLiteralTrimCharacter() {
    tableResultSetEqualTest(
        "SELECT trim('　' FROM s), trim(LEADING '　' FROM s), trim(TRAILING '　' FROM s), "
            + "trim('é' FROM s) FROM trim_table ORDER BY time",
        new String[] {"_col0", "_col1", "_col2", "_col3"},
        new String[] {
          "第一,第一,第一,第一,", "「A」,「A」,「A」,「A」,", "一,一　,一,一　,", "è,è,è,è,",
        },
        DATABASE_NAME);
  }

  @Test
  public void testMultiByteColumnTrimCharacter() {
    tableResultSetEqualTest(
        "SELECT trim(t, c), ltrim(t, c), rtrim(t, c) FROM trim_table ORDER BY time",
        new String[] {"_col0", "_col1", "_col2"},
        new String[] {"第一,第一,第一,", "「A」,「A」,「A」,", "一,一　,一,", "è,è,è,"},
        DATABASE_NAME);
  }
}
