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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.query;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class DirectAlignedQueryTabletIteratorTest {

  private static final int ROW_COUNT = 128;
  private static final IDeviceID DEVICE = new StringArrayDeviceID("root.sg.d0");
  private static final List<IMeasurementSchema> SCHEMAS =
      Arrays.asList(
          new MeasurementSchema("s0", TSDataType.INT64),
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.STRING));

  @Test
  public void testDirectAlignedMatchesRowRecordPath() throws Exception {
    final File file =
        new File(Files.createTempDirectory("direct-query").toFile(), "aligned.tsfile");
    writeAlignedFile(file);

    final Map<String, List<TabularRow>> results = new LinkedHashMap<>();
    results.put("old", read(file, false));
    results.put("direct", read(file, true));
    assertRowsEqual(results.get("old"), results.get("direct"));
  }

  private static List<TabularRow> read(final File file, final boolean direct) throws Exception {
    final Map<IDeviceID, Boolean> aligned = new LinkedHashMap<>();
    aligned.put(DEVICE, direct);
    final Map<IDeviceID, List<String>> measurements = new LinkedHashMap<>();
    measurements.put(DEVICE, Arrays.asList("s0", "s2"));
    final List<TabularRow> rows = new ArrayList<>();
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            null,
            0,
            file,
            new PrefixTreePattern("root"),
            20,
            99,
            null,
            null,
            null,
            false,
            aligned,
            measurements,
            false)) {
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        for (int row = 0; row < tablet.getRowSize(); ++row) {
          final long time = tablet.getTimestamp(row);
          final TabularRow result = new TabularRow();
          result.time = time;
          result.s0 = ((long[]) tablet.getValues()[0])[row];
          result.s2 =
              tablet.isNull(row, 1)
                  ? null
                  : ((org.apache.tsfile.utils.Binary[]) tablet.getValues()[1])[row].toString();
          rows.add(result);
        }
      }
    }
    return rows;
  }

  private static void assertRowsEqual(
      final List<TabularRow> oldRows, final List<TabularRow> directRows) {
    Assert.assertEquals(oldRows.size(), directRows.size());
    for (int i = 0; i < oldRows.size(); ++i) {
      final TabularRow oldRow = oldRows.get(i);
      final TabularRow directRow = directRows.get(i);
      Assert.assertEquals(oldRow.time, directRow.time);
      Assert.assertEquals(oldRow.s0, directRow.s0);
      Assert.assertEquals(oldRow.s2, directRow.s2);
    }
  }

  private static void writeAlignedFile(final File file) throws Exception {
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
      final Tablet tablet = new Tablet("root.sg.d0", SCHEMAS, ROW_COUNT);
      tablet.initBitMaps();
      for (int row = 0; row < ROW_COUNT; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, (long) row);
        tablet.addValue(row, 1, row * 0.5D);
        tablet.addValue(row, 2, "v" + (row % 4));
        if (row >= 30 && row < 40) {
          tablet.getBitMaps()[2].mark(row);
        }
      }
      writer.writeAligned(tablet);
    }
  }

  private static final class TabularRow {
    private long time;
    private long s0;
    private String s2;
  }
}
