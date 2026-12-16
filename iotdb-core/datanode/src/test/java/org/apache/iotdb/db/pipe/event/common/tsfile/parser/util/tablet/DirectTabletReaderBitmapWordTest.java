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

import org.junit.Test;

import java.util.Random;

import static org.junit.Assert.assertEquals;

public class DirectTabletReaderBitmapWordTest {
  @Test(timeout = 10000)
  public void testClippedAndCrossWordRuns() {
    final Random random = new Random(19);
    for (int sample = 0; sample < 1000; ++sample) {
      final RowRuns actual = new RowRuns();
      final RowRuns expected = new RowRuns();
      for (int base = 3; base < 192; base += 64) {
        final long mask = sample == 0 ? -1L : sample == 1 ? 0L : random.nextLong();
        ChunkDirectTabletReader.appendAbsentRuns(actual, mask, base);
        for (int row = 0; row < 64; ++row) {
          if ((mask & (Long.MIN_VALUE >>> row)) != 0) {
            expected.addCoalesced(base + row, base + row + 1);
          }
        }
      }
      assertEquals(expected.size(), actual.size());
      for (int i = 0; i < expected.size(); ++i) {
        assertEquals(expected.start(i), actual.start(i));
        assertEquals(expected.end(i), actual.end(i));
      }
    }
  }
}
