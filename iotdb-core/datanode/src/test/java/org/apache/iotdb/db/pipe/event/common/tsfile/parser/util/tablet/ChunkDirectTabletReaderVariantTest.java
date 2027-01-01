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

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class ChunkDirectTabletReaderVariantTest {

  private static final String TABLE_NAME = "variant_table";
  private static final String DEVICE_COLUMN = "device";
  private static final String VALUE_COLUMN = "value";
  private static final int ROW_COUNT = 4;

  @Test
  public void testPhysicalVariantChunkTypeIsRejected() {
    final UnsupportedOperationException exception =
        Assert.assertThrows(
            UnsupportedOperationException.class, () -> ColumnKind.of(TSDataType.VARIANT));

    Assert.assertEquals(
        String.format(
            DataNodeQueryMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_751BF348, TSDataType.VARIANT),
        exception.getMessage());
  }

  @Test
  public void testVariantChunkKeepsActualTypesAndNulls() throws Exception {
    for (final TSDataType actualDataType :
        Arrays.asList(TSDataType.INT32, TSDataType.INT64, TSDataType.STRING)) {
      final File file =
          new File(
              Files.createTempDirectory("table-variant-reader").toFile(),
              "variant-" + actualDataType + ".tsfile");
      writeTableModelTsFile(file, actualDataType);

      final List<TSDataType> fieldDataTypes = Collections.singletonList(TSDataType.VARIANT);
      final List<TSDataType> columnDataTypes = Arrays.asList(TSDataType.STRING, TSDataType.VARIANT);
      final Tablet tablet =
          new Tablet(
              TABLE_NAME,
              Arrays.asList(DEVICE_COLUMN, VALUE_COLUMN),
              columnDataTypes,
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
              ROW_COUNT);

      try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
        final IDeviceID deviceID = reader.getAllDevices().get(0);
        final AbstractAlignedChunkMetadata alignedChunkMetadata =
            reader.getAlignedChunkMetadata(deviceID, false).get(0);
        final List<IChunkMetadata> valueChunkMetadataList =
            alignedChunkMetadata.getValueChunkMetadataList();
        Assert.assertEquals(fieldDataTypes.size(), valueChunkMetadataList.size());
        Assert.assertNotNull(valueChunkMetadataList.get(0));
        Assert.assertTrue(valueChunkMetadataList.get(0).getStatistics().getCount() > 0);

        final Chunk timeChunk =
            reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());
        final Chunk valueChunk = reader.readMemChunk((ChunkMetadata) valueChunkMetadataList.get(0));
        Assert.assertEquals(actualDataType, valueChunk.getHeader().getDataType());
        final List<Chunk> valueChunks = Collections.singletonList(valueChunk);

        TabletColumnUtils.fillDeviceIdColumns(deviceID, tablet, columnDataTypes, 1);
        try (final ChunkDirectTabletReader directReader =
            new ChunkDirectTabletReader(
                timeChunk,
                valueChunks,
                fieldDataTypes,
                1,
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                false,
                null,
                null,
                ChunkDirectTabletReader.RowRetention.KEEP_ALL_NULL_ROWS,
                false)) {
          while (directReader.loadNextPage(bytes -> {})) {
            while (directReader.hasCurrentRow()) {
              directReader.fillTablet(tablet, tablet.getMaxRowNumber() - tablet.getRowSize());
            }
          }
        }
      }

      Assert.assertEquals(ROW_COUNT, tablet.getRowSize());
      Assert.assertFalse(tablet.isNull(0, 1));
      Assert.assertFalse(((VariantArray) tablet.getValues()[1]).isVacant(0));
      final TsPrimitiveType firstValue = (TsPrimitiveType) tablet.getValue(0, 1);
      Assert.assertEquals(actualDataType, firstValue.getDataType());
      if (actualDataType == TSDataType.INT32) {
        Assert.assertEquals(7, firstValue.getInt());
      } else if (actualDataType == TSDataType.INT64) {
        Assert.assertEquals(9_000_000_000L, firstValue.getLong());
      } else {
        Assert.assertEquals("value", firstValue.getBinary().getStringValue(StandardCharsets.UTF_8));
      }

      Assert.assertTrue(tablet.isNull(2, 1));
      Assert.assertNull(tablet.getValue(2, 1));
    }
  }

  @Test
  public void testMissingVariantValueChunkIsAllNulls() throws Exception {
    final File file =
        new File(
            Files.createTempDirectory("table-variant-null-reader").toFile(), "variant-null.tsfile");
    writeTableModelTsFile(file, TSDataType.INT32);

    final List<TSDataType> fieldDataTypes = Collections.singletonList(TSDataType.VARIANT);
    final List<TSDataType> columnDataTypes = Arrays.asList(TSDataType.STRING, TSDataType.VARIANT);
    final Tablet tablet =
        new Tablet(
            TABLE_NAME,
            Arrays.asList(DEVICE_COLUMN, VALUE_COLUMN),
            columnDataTypes,
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
            ROW_COUNT);

    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getAllDevices().get(0);
      final AbstractAlignedChunkMetadata alignedChunkMetadata =
          reader.getAlignedChunkMetadata(deviceID, false).get(0);
      final Chunk timeChunk =
          reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());

      TabletColumnUtils.fillDeviceIdColumns(deviceID, tablet, columnDataTypes, 1);
      try (final ChunkDirectTabletReader directReader =
          new ChunkDirectTabletReader(
              timeChunk,
              Collections.singletonList(null),
              fieldDataTypes,
              1,
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              false,
              null,
              null,
              ChunkDirectTabletReader.RowRetention.KEEP_ALL_NULL_ROWS,
              false)) {
        while (directReader.loadNextPage(bytes -> {})) {
          while (directReader.hasCurrentRow()) {
            directReader.fillTablet(tablet, tablet.getMaxRowNumber() - tablet.getRowSize());
          }
        }
      }
    }

    Assert.assertEquals(ROW_COUNT, tablet.getRowSize());
    for (int row = 0; row < ROW_COUNT; ++row) {
      Assert.assertTrue(tablet.isNull(row, 1));
    }
  }

  private static void writeTableModelTsFile(final File file, final TSDataType valueDataType)
      throws Exception {
    final List<IMeasurementSchema> schemaList =
        Arrays.asList(
            new MeasurementSchema(DEVICE_COLUMN, TSDataType.STRING),
            new MeasurementSchema(VALUE_COLUMN, valueDataType));
    final Tablet tablet =
        new Tablet(
            TABLE_NAME,
            Arrays.asList(DEVICE_COLUMN, VALUE_COLUMN),
            Arrays.asList(TSDataType.STRING, valueDataType),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
            ROW_COUNT);
    for (int row = 0; row < ROW_COUNT; ++row) {
      tablet.addTimestamp(row, row + 1);
      tablet.addValue(DEVICE_COLUMN, row, "d0");
    }
    switch (valueDataType) {
      case INT32 -> {
        tablet.addValue(0, VALUE_COLUMN, TSDataType.INT32, 7);
        tablet.addValue(1, VALUE_COLUMN, TSDataType.INT32, 42);
        tablet.addValue(3, VALUE_COLUMN, TSDataType.INT32, 100);
      }
      case INT64 -> {
        tablet.addValue(0, VALUE_COLUMN, TSDataType.INT64, 9_000_000_000L);
        tablet.addValue(1, VALUE_COLUMN, TSDataType.INT64, 42L);
        tablet.addValue(3, VALUE_COLUMN, TSDataType.INT64, 100L);
      }
      case STRING -> {
        tablet.addValue(0, VALUE_COLUMN, TSDataType.STRING, "value");
        tablet.addValue(1, VALUE_COLUMN, TSDataType.STRING, "forty-two");
        tablet.addValue(3, VALUE_COLUMN, TSDataType.STRING, "one-hundred");
      }
      default -> throw new IllegalArgumentException("Unexpected test data type: " + valueDataType);
    }
    tablet.addValue(VALUE_COLUMN, 2, (Object) null);
    Assert.assertFalse(tablet.isNull(0, 1));
    Assert.assertNotNull(tablet.getValue(0, 1));

    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema(
              TABLE_NAME, schemaList, Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD)));
      writer.writeTable(tablet);
    }
  }
}
