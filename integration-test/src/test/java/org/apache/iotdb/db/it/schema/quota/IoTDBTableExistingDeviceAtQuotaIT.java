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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iotdb.db.it.schema.quota;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import static org.apache.iotdb.db.it.schema.quota.IoTDBClusterQuotaIT.waitForSchemaQuotaUpdate;
import static org.junit.Assert.assertThrows;

@RunWith(IoTDBTestRunner.class)
@Category(TableLocalStandaloneIT.class)
public class IoTDBTableExistingDeviceAtQuotaIT {

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().getConfig().getCommonConfig().setClusterTimeseriesLimitThreshold(1);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  // A cold cache must not charge quota again when a write targets an already-existing device.
  @Test
  public void testExistingDeviceWriteWhenSeriesQuotaIsExhausted() throws Exception {
    try (ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
      session.executeNonQueryStatement("CREATE DATABASE quota_existing_device");
      session.executeNonQueryStatement("USE quota_existing_device");
      session.executeNonQueryStatement("CREATE TABLE t(device STRING TAG, value INT64 FIELD)");
      session.executeNonQueryStatement("INSERT INTO t(time,device,value) VALUES(1,'d0',1)");
      waitForSchemaQuotaUpdate();

      final StatementExecutionException quotaExceeded =
          assertThrows(
              StatementExecutionException.class,
              () ->
                  session.executeNonQueryStatement(
                      "INSERT INTO t(time,device,value) VALUES(2,'d1',2)"));
      Assert.assertEquals(
          quotaExceeded.getMessage(),
          TSStatusCode.SCHEMA_QUOTA_EXCEEDED.getStatusCode(),
          quotaExceeded.getStatusCode());

      session.executeNonQueryStatement("CLEAR ATTRIBUTE CACHE");
      session.executeNonQueryStatement("INSERT INTO t(time,device,value) VALUES(2,'d0',2)");
      try (SessionDataSet result =
          session.executeQueryStatement("SELECT count(value) FROM t WHERE device='d0'")) {
        Assert.assertTrue(result.hasNext());
        Assert.assertEquals(2, result.next().getFields().get(0).getLongV());
      }
    }
  }
}
