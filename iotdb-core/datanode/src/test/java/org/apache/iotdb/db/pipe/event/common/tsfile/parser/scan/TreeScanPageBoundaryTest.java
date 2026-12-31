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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.scan;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A tablet that becomes full exactly at the boundary of a page of a multi-page chunk must not make
 * the parser release the chunk: the next page of the chunk still holds rows.
 */
public class TreeScanPageBoundaryTest {

  private static final String DEVICE = "root.sg.d0";
  private static final int ROWS_PER_PAGE = 2048;
  private static final int PAGE_COUNT = 3;

  @Test
  public void testTabletFullAtAPageBoundaryKeepsTheRestOfTheChunk() throws Exception {
    final int originalPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    final int originalTabletRowSize =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletRowSize();
    final File file = File.createTempFile("tree-scan-page-boundary-", ".tsfile");
    try {
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(ROWS_PER_PAGE);
      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(ROWS_PER_PAGE);

      final List<IMeasurementSchema> schemas =
          Collections.singletonList(
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      final int rows = ROWS_PER_PAGE * PAGE_COUNT;
      try (final TsFileWriter writer = new TsFileWriter(file)) {
        writer.registerAlignedTimeseries(new PartialPath(DEVICE), schemas);
        final Tablet tablet = new Tablet(DEVICE, schemas, rows);
        for (int row = 0; row < rows; ++row) {
          tablet.addTimestamp(row, row);
          tablet.addValue("s0", row, (long) row);
        }
        writer.writeAligned(tablet);
      }

      final Set<Long> timestamps = new HashSet<>();
      int firstTabletRows = -1;
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              file,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          final Tablet parsedTablet = tabletWithIsAligned.getLeft();
          if (firstTabletRows < 0) {
            firstTabletRows = parsedTablet.getRowSize();
          }
          for (int row = 0; row < parsedTablet.getRowSize(); ++row) {
            if (!parsedTablet.isNull(row, 0)) {
              timestamps.add(parsedTablet.getTimestamp(row));
            }
          }
        }
      }

      Assert.assertEquals(ROWS_PER_PAGE, firstTabletRows);
      Assert.assertEquals(rows, timestamps.size());
      Assert.assertTrue(timestamps.contains(0L));
      Assert.assertTrue(timestamps.contains((long) rows - 1));
    } finally {
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(originalPointsInPage);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalTabletRowSize);
      Assert.assertTrue(file.delete());
    }
  }
}
