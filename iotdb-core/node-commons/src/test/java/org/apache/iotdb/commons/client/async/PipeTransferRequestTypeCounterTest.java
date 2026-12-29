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
 * distributed under the License is distributed on an "AS IS"
 * BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied.  See the License for the specific
 * language governing permissions and limitations under the
 * License.
 */

package org.apache.iotdb.commons.client.async;

import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;

import org.junit.Assert;
import org.junit.Test;

public class PipeTransferRequestTypeCounterTest {

  @Test
  public void testCountsInFlightRequestsByType() {
    final PipeTransferRequestTypeCounter counter = new PipeTransferRequestTypeCounter();

    Assert.assertEquals("-", counter.getInFlightRequestCountsByType());

    counter.requestStarted(PipeRequestType.TRANSFER_TS_FILE_SEAL.getType());
    counter.requestStarted(PipeRequestType.TRANSFER_TS_FILE_SEAL.getType());
    counter.requestStarted(PipeRequestType.TRANSFER_TS_FILE_PIECE.getType());
    Assert.assertEquals(
        "TRANSFER_TS_FILE_PIECE=1, TRANSFER_TS_FILE_SEAL=2",
        counter.getInFlightRequestCountsByType());

    counter.requestFinished(PipeRequestType.TRANSFER_TS_FILE_SEAL.getType());
    counter.requestFinished(PipeRequestType.TRANSFER_TS_FILE_PIECE.getType());
    counter.requestFinished(PipeRequestType.TRANSFER_TS_FILE_SEAL.getType());
    Assert.assertEquals("-", counter.getInFlightRequestCountsByType());
  }

  @Test
  public void testUnknownRequestTypeIsReportedByNumericType() {
    final PipeTransferRequestTypeCounter counter = new PipeTransferRequestTypeCounter();
    counter.requestStarted((short) -1);

    Assert.assertEquals("-1=1", counter.getInFlightRequestCountsByType());

    counter.requestFinished((short) -1);
    Assert.assertEquals("-", counter.getInFlightRequestCountsByType());
  }
}
