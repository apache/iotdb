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

package org.apache.iotdb.db.queryengine.execution.exchange.sink;

public interface ISinkChannel extends ISink {

  /** Open the channel, should only be called once on each ISinkChannel. */
  void open();

  /** Return true if current channel has no more data. */
  boolean isNoMoreTsBlocks();

  /** Return the number of TsBlocks the channel has in buffer. */
  int getNumOfBufferedTsBlocks();

  /** Return true if this channel has completed normal {@link #close()} cleanup. */
  default boolean isClosedNormally() {
    return isClosed() && !isAborted();
  }

  void checkState();
}
