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

package org.apache.iotdb.db.schemaengine.metric;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.db.schemaengine.rescon.ISchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.memory.ReleaseFlushMonitor;
import org.apache.iotdb.metrics.AbstractMetricService;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class SchemaMetricManager {

  private final Map<Integer, ISchemaRegionMetric> schemaRegionMetricMap = new ConcurrentHashMap<>();
  private final ISchemaEngineMetric engineMetric;
  private final AbstractMetricService metricService;

  public SchemaMetricManager(ISchemaEngineStatistics engineStatistics) {
    this(engineStatistics, MetricService.getInstance());
  }

  SchemaMetricManager(
      ISchemaEngineStatistics engineStatistics, AbstractMetricService metricService) {
    this.metricService = metricService;
    if (CommonDescriptor.getInstance().getConfig().getSchemaEngineMode().equals("Memory")) {
      engineMetric = new SchemaEngineMemMetric(engineStatistics.getAsMemSchemaEngineStatistics());
    } else {
      SchemaEngineCachedMetric schemaEngineCachedMetric =
          new SchemaEngineCachedMetric(engineStatistics.getAsCachedSchemaEngineStatistics());
      engineMetric = schemaEngineCachedMetric;
      ReleaseFlushMonitor.getInstance().setEngineMetric(schemaEngineCachedMetric);
    }
    metricService.addMetricSet(engineMetric);
  }

  public ISchemaEngineMetric getEngineMetric() {
    return engineMetric;
  }

  public void addSchemaRegionMetric(int schemaRegionId, ISchemaRegionMetric schemaRegionMetric) {
    schemaRegionMetricMap.put(schemaRegionId, schemaRegionMetric);
    try {
      metricService.addMetricSet(schemaRegionMetric);
    } catch (RuntimeException | Error e) {
      try {
        schemaRegionMetric.unbindFrom(metricService);
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      } finally {
        schemaRegionMetricMap.remove(schemaRegionId, schemaRegionMetric);
      }
      throw e;
    }
  }

  public void removeSchemaRegionMetric(int schemaRegionId) {
    ISchemaRegionMetric schemaRegionMetric = schemaRegionMetricMap.remove(schemaRegionId);
    if (schemaRegionMetric != null) {
      metricService.removeMetricSet(schemaRegionMetric);
    }
  }

  public ISchemaRegionMetric getSchemaRegionMetric(int schemaRegionId) {
    return schemaRegionMetricMap.get(schemaRegionId);
  }

  public void clear() {
    metricService.removeMetricSet(engineMetric);
    for (ISchemaRegionMetric regionMetric : schemaRegionMetricMap.values()) {
      metricService.removeMetricSet(regionMetric);
    }
    schemaRegionMetricMap.clear();
  }
}
