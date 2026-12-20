/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache;

import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Collections;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

public class TableDeviceLastCacheTest {

  private static final String DATABASE = "sg_last_cache_test";
  private static final String TABLE = "t_last_cache_test";

  @BeforeClass
  public static void prepareTableCache() {
    final TsTable table = new TsTable(TABLE);
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    table.addColumnSchema(
        new FieldColumnSchema("s1", TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    DataNodeTableCache.getInstance().preUpdateTable(DATABASE, table, null);
    DataNodeTableCache.getInstance().commitUpdateTable(DATABASE, TABLE, null, null);
  }

  @AfterClass
  public static void clearTableCache() {
    DataNodeTableCache.getInstance().invalid(DATABASE);
  }

  @Test
  public void testQueryFieldTimesDoNotInitializeAlignedTime() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(true);
    cache.initOrInvalidateLastCache(DATABASE, TABLE, new String[] {"", "s1"}, false);
    final TimeValuePair historicalValue = new TimeValuePair(2L, new TsPrimitiveType.TsInt(20));

    cache.updateOrDelete(new String[] {"s1"}, null, new TimeValuePair[] {historicalValue});

    Assert.assertEquals(historicalValue, cache.getTimeValuePair("s1"));
    Assert.assertNull(cache.getTimeValuePair(""));
    Assert.assertFalse(cache.getLastRow("", Collections.singletonList("s1")).isPresent());

    cache.updateOrDelete(
        new String[] {"", "s1"},
        null,
        new TimeValuePair[] {
          new TimeValuePair(7L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE),
          new TimeValuePair(7L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE)
        });

    Assert.assertEquals(historicalValue, cache.getTimeValuePair("s1"));
    Optional<Pair<OptionalLong, TsPrimitiveType[]>> result =
        cache.getLastRow("", Collections.singletonList("s1"));
    Assert.assertTrue(result.isPresent());
    Assert.assertEquals(OptionalLong.of(7L), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {TableDeviceLastCache.PLACEHOLDER_NO_VALUE}, result.get().getRight());

    final TimeValuePair newerFieldValue = new TimeValuePair(8L, new TsPrimitiveType.TsInt(80));
    cache.updateOrDelete(new String[] {"s1"}, null, new TimeValuePair[] {newerFieldValue});
    Assert.assertEquals(newerFieldValue, cache.getTimeValuePair("s1"));
    Assert.assertEquals(7L, cache.getTimeValuePair("").getTimestamp());
  }

  @Test
  public void testLazyUpdateOnlyComposesCachedMeasurements() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);
    cache.initOrInvalidateLastCache(null, null, new String[] {"s1"}, false);
    final AtomicInteger composedValueCount = new AtomicInteger();

    cache.tryUpdate(
        new String[] {"s1", "s2"},
        null,
        new LastCacheUpdateSource() {
          @Override
          public long getLastCacheTimestamp() {
            return 1L;
          }

          @Override
          public boolean hasLastCacheValue(final int index) {
            return true;
          }

          @Override
          public TimeValuePair getLastCacheValue(final int index) {
            composedValueCount.incrementAndGet();
            return new TimeValuePair(1L, new TsPrimitiveType.TsInt(index + 1));
          }
        });

    Assert.assertEquals(1, composedValueCount.get());
    Assert.assertEquals(
        new TimeValuePair(1L, new TsPrimitiveType.TsInt(1)), cache.getTimeValuePair("s1"));
    Assert.assertNull(cache.getTimeValuePair("s2"));
  }

  @Test
  public void testKnownNullTimePreservesHistoricalValueAndClearsOnNewerValue() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);

    cache.initOrInvalidateLastCache(null, null, new String[] {"", "s1"}, false);

    final TimeValuePair historicalValue = new TimeValuePair(1L, new TsPrimitiveType.TsInt(1));
    cache.tryUpdate(
        new String[] {"", "s1"},
        new TimeValuePair[] {
          new TimeValuePair(1L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE), historicalValue
        });
    cache.tryUpdate(
        new String[] {"s1"},
        new TimeValuePair[] {new TimeValuePair(2L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE)});

    Assert.assertEquals(historicalValue, cache.getTimeValuePair("s1"));
    Optional<Pair<OptionalLong, TsPrimitiveType[]>> result =
        cache.getLastRow("", Collections.singletonList("s1"));
    Assert.assertTrue(result.isPresent());
    Assert.assertEquals(OptionalLong.of(2L), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {TableDeviceLastCache.PLACEHOLDER_NO_VALUE}, result.get().getRight());

    final TimeValuePair newerValue = new TimeValuePair(3L, new TsPrimitiveType.TsInt(3));
    cache.tryUpdate(new String[] {"s1"}, new TimeValuePair[] {newerValue});

    Assert.assertEquals(newerValue, cache.getTimeValuePair("s1"));
    result = cache.getLastRow("", Collections.singletonList("s1"));
    Assert.assertTrue(result.isPresent());
    Assert.assertEquals(OptionalLong.of(3L), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {new TsPrimitiveType.TsInt(3)}, result.get().getRight());
  }

  @Test
  public void testLastQueryAllNullDeletesCachedValue() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);
    cache.initOrInvalidateLastCache(null, null, new String[] {"s1"}, false);
    final TimeValuePair value = new TimeValuePair(10L, new TsPrimitiveType.TsInt(10));

    cache.updateOrDelete(new String[] {"s1"}, null, new TimeValuePair[] {value});
    Assert.assertEquals(value, cache.getTimeValuePair("s1"));

    final int diff =
        cache.updateOrDelete(
            new String[] {"s1"},
            null,
            new TimeValuePair[] {TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN});
    Assert.assertNull(cache.getTimeValuePair("s1"));
    Assert.assertTrue(diff < 0);
  }

  @Test
  public void testLastQueryValueDoesNotOverwriteCachedAllNull() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);
    cache.initOrInvalidateLastCache(null, null, new String[] {"s1"}, false);

    cache.updateOrDelete(
        new String[] {"s1"},
        null,
        new TimeValuePair[] {TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN});
    Assert.assertSame(TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN, cache.getTimeValuePair("s1"));

    final int diff =
        cache.updateOrDelete(
            new String[] {"s1"},
            null,
            new TimeValuePair[] {new TimeValuePair(10L, new TsPrimitiveType.TsInt(10))});
    Assert.assertNull(cache.getTimeValuePair("s1"));
    Assert.assertTrue(diff < 0);
  }

  @Test
  public void testLastQueryValueBackfillsDeclaredPlaceholder() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);
    cache.initOrInvalidateLastCache(null, null, new String[] {"s1"}, false);
    final TimeValuePair value = new TimeValuePair(10L, new TsPrimitiveType.TsInt(10));

    cache.updateOrDelete(new String[] {"s1"}, null, new TimeValuePair[] {value});

    Assert.assertEquals(value, cache.getTimeValuePair("s1"));
    Assert.assertNull(cache.getTimeValuePair(""));
  }

  @Test
  public void testLastQuerySkipsClearedEntry() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);
    cache.initOrInvalidateLastCache(null, null, new String[] {"s1"}, false);
    cache.invalidate("s1");

    cache.updateOrDelete(
        new String[] {"s1"},
        null,
        new TimeValuePair[] {new TimeValuePair(10L, new TsPrimitiveType.TsInt(10))});

    Assert.assertNull(cache.getTimeValuePair("s1"));
  }

  @Test
  public void testInvalidateAbsentMeasurementDoesNotSubtractSize() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);

    final int diff = cache.initOrInvalidateLastCache(null, null, new String[] {"s1"}, true);

    Assert.assertEquals(0, diff);
  }

  @Test
  public void testInvalidateMeasurementClearsKnownNullTimeAndAlignedTime() {
    final TableDeviceLastCache cache = new TableDeviceLastCache(false);

    cache.initOrInvalidateLastCache(null, null, new String[] {"", "s1"}, false);
    cache.tryUpdate(
        new String[] {"", "s1"},
        new TimeValuePair[] {
          new TimeValuePair(2L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE),
          new TimeValuePair(2L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE)
        });

    Assert.assertTrue(cache.getLastRow("", Collections.singletonList("s1")).isPresent());
    Assert.assertNotNull(cache.getTimeValuePair(""));

    cache.invalidate("s1");

    Assert.assertFalse(cache.getLastRow("", Collections.singletonList("s1")).isPresent());
    Assert.assertNull(cache.getTimeValuePair(""));
    Assert.assertNull(cache.getTimeValuePair("s1"));
  }
}
