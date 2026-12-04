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

/**
 * A reader that decodes the pages of one chunk (or of one aligned chunk group) straight into the
 * typed arrays of a {@link Tablet}, with no {@code BatchData} or {@code TsBlock} in between.
 *
 * <p>It is the common contract of the aligned chunk group reader, which serves both models, and of
 * the non-aligned series reader of the tree model, so that the TsFile parser of a pipe only has to
 * drive pages and tablets.
 */
public interface TabletPageReader extends AutoCloseable {

  /** Whether the current page still has a row that is not parsed. */
  boolean hasCurrentRow();

  /** The number of rows of the current page that are not parsed. */
  int remainingRows();

  /** The number of rows the current page holds, whatever the time range of the parser is. */
  int pageRowCount();

  /**
   * The uncompressed size of the variable length values of the current page, used to estimate the
   * memory cost of the tablet that will be built from it.
   */
  long binaryValueBytes();

  /** The memory the decoded pages of the current page group occupy. */
  long currentPageRamBytes();

  /** Whether the chunk has a page that is not parsed yet. */
  boolean hasNextPage();

  /**
   * The uncompressed bytes of the next page, used to reserve its memory before it is decompressed.
   * The peek costs one header parse per column and consumes nothing, so a retry after an
   * out-of-memory error can reserve the same page again.
   */
  long peekNextPageBytes();

  /**
   * Moves to the next page that has a row in the time range of the parser.
   *
   * @return whether such a page exists
   */
  boolean loadNextPage() throws IOException;

  /**
   * Decodes the rows of the current page into the given tablet, starting at its current row.
   *
   * @param maxRows the number of rows the tablet can still hold
   */
  void fillTablet(Tablet tablet, int maxRows);

  /** The present values of the current page per column, or null when they are not tracked. */
  long[] parsedCounts();

  /** The values of the current page that survive per column, or null when they are not tracked. */
  long[] expectedCounts();

  @Override
  void close();
}
