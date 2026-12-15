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

package org.apache.iotdb.db.pipe.source;

import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.historical.PipeHistoricalDataRegionTsFileAndDeletionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionHybridSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionTsFileSource;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeParameterNotValidException;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;

import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class IoTDBDataRegionSourceTest {
  @Test
  public void testSubscriptionRealtimeModeSelectsExpectedSource() throws Exception {
    for (final String[] modeAndExpectedSource :
        new String[][] {
          {
            TopicConstant.REALTIME_MODE_STREAM_VALUE,
            PipeRealtimeDataRegionHybridSource.class.getName()
          },
          {
            TopicConstant.REALTIME_MODE_BATCH_VALUE,
            PipeRealtimeDataRegionTsFileSource.class.getName()
          }
        }) {
      final TopicMeta topicMeta =
          new TopicMeta(
              "topic",
              1L,
              Map.of(
                  TopicConstant.PATH_KEY,
                  "root.**",
                  TopicConstant.REALTIME_MODE_KEY,
                  modeAndExpectedSource[0]));
      try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
        extractor.validate(
            new PipeParameterValidator(
                new PipeParameters(topicMeta.generateExtractorAttributes("user"))));
        Assert.assertEquals(
            modeAndExpectedSource[1],
            extractor.getRealtimeSourceForCompletion().getClass().getName());
      }
    }
  }

  @Test
  public void testIoTDBDataRegionExtractor() {
    try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
      extractor.validate(
          new PipeParameterValidator(
              new PipeParameters(
                  new HashMap<String, String>() {
                    {
                      put(PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY, Boolean.TRUE.toString());
                      put(
                          PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY,
                          Boolean.TRUE.toString());
                      put(
                          PipeSourceConstant.EXTRACTOR_REALTIME_MODE_KEY,
                          PipeSourceConstant.EXTRACTOR_REALTIME_MODE_HYBRID_VALUE);
                    }
                  })));
    } catch (final Exception e) {
      Assert.fail();
    }
  }

  @Test
  public void testLooseRangeTrue() throws Exception {
    for (final String key :
        List.of(
            "loose-range",
            PipeSourceConstant.SOURCE_LOOSE_RANGE_KEY,
            PipeSourceConstant.EXTRACTOR_LOOSE_RANGE_KEY)) {
      assertLooseRange(Map.of(key, " TrUe "), true, true, true, true);
    }
    for (final String key :
        List.of(
            "history.loose-range",
            PipeSourceConstant.SOURCE_HISTORY_LOOSE_RANGE_KEY,
            PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_KEY)) {
      assertLooseRange(Map.of(key, "true"), true, true, false, false);
    }
    for (final String key :
        List.of(
            "realtime.loose-range",
            PipeSourceConstant.SOURCE_REALTIME_LOOSE_RANGE_KEY,
            PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_KEY)) {
      assertLooseRange(Map.of(key, "true"), false, false, true, true);
    }
    assertLooseRange(
        Map.of(
            PipeSourceConstant.SOURCE_HISTORY_LOOSE_RANGE_KEY, "true",
            PipeSourceConstant.SOURCE_REALTIME_LOOSE_RANGE_KEY, "true"),
        true,
        true,
        true,
        true);
    assertLooseRange(
        Map.of(
            PipeSourceConstant.SOURCE_HISTORY_LOOSE_RANGE_KEY, "time, path",
            PipeSourceConstant.SOURCE_REALTIME_LOOSE_RANGE_KEY, "all"),
        true,
        true,
        true,
        true);
  }

  @Test
  public void testLooseRangeFalse() throws Exception {
    for (final String key :
        List.of(
            "loose-range",
            PipeSourceConstant.SOURCE_LOOSE_RANGE_KEY,
            PipeSourceConstant.EXTRACTOR_LOOSE_RANGE_KEY)) {
      assertLooseRange(Map.of(key, " FaLsE "), false, false, false, false);
    }
    for (final String key :
        List.of(
            "history.loose-range",
            PipeSourceConstant.SOURCE_HISTORY_LOOSE_RANGE_KEY,
            PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_KEY)) {
      assertLooseRange(Map.of(key, " FaLsE "), false, false, false, false);
    }
    for (final String key :
        List.of(
            "realtime.loose-range",
            PipeSourceConstant.SOURCE_REALTIME_LOOSE_RANGE_KEY,
            PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_KEY)) {
      assertLooseRange(Map.of(key, " FaLsE "), false, false, false, false);
    }
  }

  @Test
  public void testStageLooseRangeOverridesGlobalLooseRange() throws Exception {
    assertLooseRange(Map.of(), false, false, false, false);
    assertLooseRange(
        Map.of(
            PipeSourceConstant.SOURCE_LOOSE_RANGE_KEY, "true",
            PipeSourceConstant.SOURCE_HISTORY_LOOSE_RANGE_KEY, "time",
            PipeSourceConstant.SOURCE_REALTIME_LOOSE_RANGE_KEY, "path"),
        true,
        false,
        false,
        true);
  }

  @Test
  public void testLooseRangeConflictsWithStrictMode() throws Exception {
    try (final IoTDBDataRegionSource source = new IoTDBDataRegionSource()) {
      final PipeParameters parameters =
          new PipeParameters(
              Map.of("loose-range", "true", PipeSourceConstant.SOURCE_MODE_STRICT_KEY, "true"));
      Assert.assertThrows(
          PipeParameterNotValidException.class,
          () -> source.validate(new PipeParameterValidator(parameters)));
    }
  }

  private static void assertLooseRange(
      final Map<String, String> attributes,
      final boolean historicalTime,
      final boolean historicalPath,
      final boolean realtimeTime,
      final boolean realtimePath)
      throws Exception {
    try (final IoTDBDataRegionSource source = new IoTDBDataRegionSource()) {
      source.validate(new PipeParameterValidator(new PipeParameters(attributes)));

      final Object historicalSource =
          readField(IoTDBDataRegionSource.class, source, "historicalSource");
      final Object realtimeSource = source.getRealtimeSourceForCompletion();
      Assert.assertEquals(
          historicalTime,
          readField(
              PipeHistoricalDataRegionTsFileAndDeletionSource.class,
              historicalSource,
              "sloppyTimeRange"));
      Assert.assertEquals(
          historicalPath,
          readField(
              PipeHistoricalDataRegionTsFileAndDeletionSource.class,
              historicalSource,
              "sloppyPattern"));
      Assert.assertEquals(
          realtimeTime,
          readField(PipeRealtimeDataRegionSource.class, realtimeSource, "sloppyTimeRange"));
      Assert.assertEquals(
          realtimePath,
          readField(PipeRealtimeDataRegionSource.class, realtimeSource, "sloppyPattern"));
    }
  }

  private static Object readField(final Class<?> type, final Object target, final String name)
      throws ReflectiveOperationException {
    final Field field = type.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  @Test
  public void testTsFileParserParameter() throws Exception {
    for (final String parser : new String[] {"query", "scan"}) {
      try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
        extractor.validate(
            new PipeParameterValidator(
                new PipeParameters(
                    new HashMap<String, String>() {
                      {
                        put(PipeSourceConstant.SOURCE_TSFILE_PARSER_KEY, parser);
                      }
                    })));
      }
    }

    try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
      Assert.assertThrows(
          PipeParameterNotValidException.class,
          () ->
              extractor.validate(
                  new PipeParameterValidator(
                      new PipeParameters(
                          new HashMap<String, String>() {
                            {
                              put(PipeSourceConstant.SOURCE_TSFILE_PARSER_KEY, "invalid");
                            }
                          }))));
    }
  }

  @Test
  public void testSkipOnFailedCloseParameter() throws Exception {
    for (final String value : new String[] {Boolean.TRUE.toString(), Boolean.FALSE.toString()}) {
      try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
        extractor.validate(
            new PipeParameterValidator(
                new PipeParameters(
                    Map.of(PipeSourceConstant.SOURCE_SKIP_ON_FAILED_CLOSE_KEY, value))));
      }
    }

    try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
      Assert.assertThrows(
          PipeParameterNotValidException.class,
          () ->
              extractor.validate(
                  new PipeParameterValidator(
                      new PipeParameters(
                          Map.of(PipeSourceConstant.SOURCE_SKIP_ON_FAILED_CLOSE_KEY, "invalid")))));
    }
  }

  @Test
  public void testIoTDBDataRegionExtractorWithPattern() {
    Assert.assertEquals(
        IllegalArgumentException.class,
        testIoTDBDataRegionExtractorWithPattern("root.a-b").getClass());
    Assert.assertEquals(
        IllegalArgumentException.class,
        testIoTDBDataRegionExtractorWithPattern("root.1.a").getClass());
    Assert.assertEquals(
        IllegalArgumentException.class, testIoTDBDataRegionExtractorWithPattern("r").getClass());
    Assert.assertEquals(
        IllegalArgumentException.class, testIoTDBDataRegionExtractorWithPattern("").getClass());
    Assert.assertEquals(
        IllegalArgumentException.class, testIoTDBDataRegionExtractorWithPattern("123").getClass());
    Assert.assertEquals(
        IllegalArgumentException.class,
        testIoTDBDataRegionExtractorWithPattern("root.a b").getClass());
    Assert.assertEquals(
        IllegalArgumentException.class,
        testIoTDBDataRegionExtractorWithPattern("root.a+b").getClass());
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.ab."));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.a#b"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.一二三"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.一二。三"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root."));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.ab"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.a.b.c.1e2"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.`a-b`"));
    Assert.assertNull(testIoTDBDataRegionExtractorWithPattern("root.1"));
  }

  public Exception testIoTDBDataRegionExtractorWithPattern(final String pattern) {
    try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
      extractor.validate(
          new PipeParameterValidator(
              new PipeParameters(
                  new HashMap<String, String>() {
                    {
                      put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, pattern);
                    }
                  })));
    } catch (final Exception e) {
      return e;
    }
    return null;
  }

  @Test(expected = IllegalArgumentException.class)
  public void testIoTDBDataRegionExtractorWithDeletionAndPattern() throws Exception {
    try (final IoTDBDataRegionSource extractor = new IoTDBDataRegionSource()) {
      extractor.validate(
          new PipeParameterValidator(
              new PipeParameters(
                  new HashMap<String, String>() {
                    {
                      put(PipeSourceConstant.EXTRACTOR_PATTERN_KEY, "root.db");
                      put(PipeSourceConstant.EXTRACTOR_INCLUSION_KEY, "data.delete");
                    }
                  })));
    }
  }
}
