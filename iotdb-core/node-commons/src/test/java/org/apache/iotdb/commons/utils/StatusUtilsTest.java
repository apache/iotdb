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

package org.apache.iotdb.commons.utils;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.util.Arrays;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class StatusUtilsTest {

  @Test
  public void testDeterministicTransactionFailureClassification() {
    assertFalse(StatusUtils.isDeterministicTransactionFailure(null));
    assertTrue(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.SEMANTIC_ERROR.getStatusCode())));
    assertTrue(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.TABLE_NOT_EXISTS.getStatusCode())));
    assertTrue(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.COLUMN_IN_PRE_ALTER.getStatusCode())));
    assertTrue(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.LBAC_ACCESS_DENIED.getStatusCode())));
    assertFalse(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode())));
    assertFalse(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode())));
    assertFalse(
        StatusUtils.isDeterministicTransactionFailure(
            new TSStatus(TSStatusCode.MULTIPLE_ERROR.getStatusCode())));

    final TSStatus allDeterministic =
        new TSStatus(TSStatusCode.MULTIPLE_ERROR.getStatusCode())
            .setSubStatus(
                Arrays.asList(
                    new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
                    new TSStatus(TSStatusCode.COLUMN_IN_PRE_DELETE.getStatusCode()),
                    new TSStatus(TSStatusCode.COLUMN_IN_PRE_ALTER.getStatusCode())));
    assertTrue(StatusUtils.isDeterministicTransactionFailure(allDeterministic));

    final TSStatus mixed =
        new TSStatus(TSStatusCode.MULTIPLE_ERROR.getStatusCode())
            .setSubStatus(
                Arrays.asList(
                    new TSStatus(TSStatusCode.SEMANTIC_ERROR.getStatusCode()),
                    new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode())));
    assertFalse(StatusUtils.isDeterministicTransactionFailure(mixed));
  }
}
