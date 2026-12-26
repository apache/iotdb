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
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.schemaengine.metric;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.db.schemaengine.rescon.ISchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.rescon.MemSchemaEngineStatistics;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.metricsets.IMetricSet;

import org.junit.Test;

import java.util.Collections;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SchemaMetricManagerTest {

  @Test
  public void failedRegionMetricBindingUnbindsPartialMetrics() {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final String originalSchemaEngineMode = commonConfig.getSchemaEngineMode();
    commonConfig.setSchemaEngineMode("Memory");
    final AbstractMetricService metricService = mock(AbstractMetricService.class);
    final ISchemaEngineStatistics engineStatistics = mock(ISchemaEngineStatistics.class);
    final MemSchemaEngineStatistics memoryStatistics = mock(MemSchemaEngineStatistics.class);
    when(engineStatistics.getAsMemSchemaEngineStatistics()).thenReturn(memoryStatistics);
    when(memoryStatistics.getTable2DevicesNumMap()).thenReturn(Collections.emptyMap());
    final SchemaMetricManager metricManager =
        new SchemaMetricManager(engineStatistics, metricService);
    final ISchemaRegionMetric regionMetric = mock(ISchemaRegionMetric.class);
    final IllegalStateException failure =
        new IllegalStateException("injected schema region metric binding failure");
    doThrow(failure).when(regionMetric).bindTo(metricService);
    doAnswer(
            invocation -> {
              final IMetricSet metricSet = invocation.getArgument(0);
              if (metricSet == regionMetric) {
                metricSet.bindTo(metricService);
              }
              return null;
            })
        .when(metricService)
        .addMetricSet(any(IMetricSet.class));

    try {
      try {
        metricManager.addSchemaRegionMetric(1, regionMetric);
        fail("Expected schema region metric binding to fail");
      } catch (IllegalStateException expected) {
        assertSame(failure, expected);
      }

      assertNull(metricManager.getSchemaRegionMetric(1));
      verify(regionMetric).unbindFrom(metricService);
    } finally {
      metricManager.clear();
      commonConfig.setSchemaEngineMode(originalSchemaEngineMode);
    }
  }
}
