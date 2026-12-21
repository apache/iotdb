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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.calc.transformation.dag.util.CommonTransformUtils;
import org.apache.iotdb.commons.schema.filter.SchemaFilter;
import org.apache.iotdb.commons.schema.filter.SchemaFilterVisitor;
import org.apache.iotdb.commons.schema.filter.impl.StringValueFilterVisitor;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.AttributeFilter;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.TagFilter;
import org.apache.iotdb.commons.schema.filter.impl.values.ComparisonFilter;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.AlignedDeviceEntry;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.utils.Binary;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DeviceInCacheFilterVisitor extends SchemaFilterVisitor<AlignedDeviceEntry> {

  private final Map<String, Integer> attributeIndexMap = new HashMap<>();
  private final Map<String, Binary> binaryLiterals;

  DeviceInCacheFilterVisitor(
      final List<String> attributeColumns, final boolean compareAttributesAsBinary) {
    binaryLiterals = compareAttributesAsBinary ? new HashMap<>() : null;
    for (int i = 0; i < attributeColumns.size(); i++) {
      attributeIndexMap.put(attributeColumns.get(i), i);
    }
  }

  @Override
  protected Boolean visitNode(final SchemaFilter filter, final AlignedDeviceEntry deviceEntry) {
    throw new UnsupportedOperationException(
        String.format(
            DataNodeQueryMessages
                .QUERY_EXCEPTION_THE_SCHEMA_FILTER_TYPE_S_IS_NOT_SUPPORTED_200D1E0B,
            filter.getSchemaFilterType()));
  }

  @Override
  public Boolean visitTagFilter(final TagFilter filter, final AlignedDeviceEntry deviceEntry) {
    // The first segment is "tableName", skip it
    final int index = filter.getIndex() + 1;
    return filter
        .getChild()
        .accept(StringValueFilterVisitor.getInstance(), (String) deviceEntry.getNthSegment(index));
  }

  @Override
  public Boolean visitAttributeFilter(
      final AttributeFilter filter, final AlignedDeviceEntry deviceEntry) {
    final Binary attributeValue =
        deviceEntry.getAttributeColumnValues()[attributeIndexMap.get(filter.getKey())];
    if (binaryLiterals != null && filter.getChild() instanceof ComparisonFilter comparison) {
      if (attributeValue == null) {
        return null;
      }
      // Match SQL's byte ordering, which can differ from String.compareTo for supplementary
      // characters. Encode each bound once for all devices in this query.
      final Binary bound =
          binaryLiterals.computeIfAbsent(
              comparison.getValue(), value -> new Binary(value, TSFileConfig.STRING_CHARSET));
      final int result = CommonTransformUtils.compare(attributeValue, bound);
      return switch (comparison.getOperator()) {
        case LESS_THAN -> result < 0;
        case LESS_THAN_OR_EQUAL -> result <= 0;
        case GREATER_THAN -> result > 0;
        case GREATER_THAN_OR_EQUAL -> result >= 0;
        case NOT_EQUAL -> result != 0;
      };
    }
    return filter
        .getChild()
        .accept(
            StringValueFilterVisitor.getInstance(),
            attributeValue == null
                ? null
                : attributeValue.getStringValue(TSFileConfig.STRING_CHARSET));
  }
}
