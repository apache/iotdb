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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.util.function.LongConsumer;

/**
 * Decodes the pages of a chunk (or an aligned chunk group) straight into a {@link Tablet}, with no
 * {@code BatchData} or {@code TsBlock} in between.
 */
public interface TabletPageReader extends AutoCloseable {

  /** Whether the current page still has a row that is not parsed. */
  boolean hasCurrentRow();

  /** The number of rows of the current page that are not parsed. */
  int remainingRows();

  /** The number of rows the current page holds, whatever the time range of the parser is. */
  int pageRowCount();

  /** The size of the variable-length values of the current page, used for the tablet estimate. */
  long binaryValueBytes();

  /** The memory the decoded pages of the current page group occupy. */
  long currentPageRamBytes();

  /** Whether the chunk has a page that is not parsed yet. */
  boolean hasNextPage();

  /** Moves to the next page with a row in the parser range. */
  default boolean loadNextPage() throws IOException {
    return loadNextPage(bytes -> {});
  }

  /**
   * Reserve from the parsed headers before consuming a page body. A failed reservation is
   * retryable.
   */
  boolean loadNextPage(LongConsumer reserve) throws IOException;

  /** Decodes the current page into the tablet; {@code maxRows} is the remaining capacity. */
  void fillTablet(Tablet tablet, int maxRows);

  /** The present values of the current page per column, or null when they are not tracked. */
  long[] parsedCounts();

  /** The values of the current page that survive per column, or null when they are not tracked. */
  long[] expectedCounts();

  /** Whether the reader holds point counts that were not reported to the caller yet. */
  boolean hasPendingPointCounts();

  /** Clears the point counts that the caller has already reported. */
  void resetPendingPointCounts();

  @Override
  void close();
}
