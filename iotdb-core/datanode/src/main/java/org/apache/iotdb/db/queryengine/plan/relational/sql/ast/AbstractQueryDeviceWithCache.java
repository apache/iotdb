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

package org.apache.iotdb.db.queryengine.plan.relational.sql.ast;

import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.AstMemoryEstimationHelper;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NodeLocation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.info.impl.ShowDevicesResult;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public abstract class AbstractQueryDeviceWithCache extends AbstractTraverseDevice {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(AbstractQueryDeviceWithCache.class);

  // For query devices fully in cache
  protected List<ShowDevicesResult> results = new ArrayList<>();

  protected AbstractQueryDeviceWithCache(
      final NodeLocation location, final Table table, final Expression rawExpression) {
    super(location, table, rawExpression);
  }

  protected AbstractQueryDeviceWithCache(final String database, final String tableName) {
    super(database, tableName);
  }

  /**
   * Copies only the parsed input of a device query into a fresh analysis working statement.
   *
   * <p>The analyzer and schema fetcher populate {@link AbstractTraverseDevice} with resolved names,
   * translated predicates, cache results, and partition filters. A parsed statement, however, may
   * be retained by a prepared statement and analyzed again by another execution or by a dispatch
   * retry. Cache results, column headers, partition keys, and tag/fuzzy filters are therefore not
   * carried into the working statement, so every execution starts from the same parsed input.
   *
   * <p>The raw {@code where} tree is intentionally shared with the parser-owned statement. This
   * analysis path treats it as read-only: expression rewriters return a replacement root (possibly
   * reusing unchanged nodes), and only the working statement's {@code where} reference is replaced.
   * Schema predicate parsing also only reads the AST and stores derived filters on the working
   * statement. A deep expression copy would therefore add per-execution cost without improving
   * retry isolation.
   */
  protected AbstractQueryDeviceWithCache(final AbstractQueryDeviceWithCache source) {
    super(source.getLocation().orElse(null), source.table, source.where);
    this.database = source.database;
    this.tableName = source.tableName;
  }

  public abstract AbstractQueryDeviceWithCache copyForAnalysis();

  public boolean parseRawExpression(
      final TsTable tableInstance,
      final List<String> attributeColumns,
      final MPPQueryContext context) {
    if (Objects.isNull(where)) {
      return true;
    }
    final Map<String, List<DeviceEntry>> hitCacheEntries = new HashMap<>();
    hitCacheEntries.put(database, new ArrayList<>());

    final boolean needFetch =
        super.parseWhere(hitCacheEntries, tableInstance, attributeColumns, context);
    if (!needFetch) {
      context.reserveMemoryForFrontEnd(
          hitCacheEntries.values().stream()
              .flatMap(List::stream)
              .map(DeviceEntry::ramBytesUsed)
              .reduce(0L, Long::sum));
      results =
          hitCacheEntries.values().stream()
              .flatMap(List::stream)
              .map(
                  deviceEntry -> {
                    final ShowDevicesResult result =
                        ShowDevicesResult.convertDeviceEntry2ShowDeviceResult(
                            deviceEntry,
                            attributeColumns,
                            TreeViewSchema.isTreeViewTable(tableInstance)
                                ? TreeViewSchema.getPrefixPattern(tableInstance).getNodeLength() - 1
                                : 0);
                    result.setVariantColumnTypesProvider(
                        () ->
                            getCachedVariantColumnTypes(
                                database, tableInstance, deviceEntry.getDeviceID()));
                    return result;
                  })
              .collect(Collectors.toList());
    }
    return needFetch;
  }

  // Variant types of the cached devices are read lazily from TableDeviceSchemaCache, UNKNOWN when
  // the variant cache of the device is not loaded
  private static Map<String, TSDataType> getCachedVariantColumnTypes(
      final String database, final TsTable tableInstance, final IDeviceID deviceID) {
    final TsTable.AttributeAndVariantInfo attributeAndVariantInfo =
        tableInstance.getAttributeAndVariantColumnInfo();
    final Map<String, Integer> variantColumnIndexMap =
        attributeAndVariantInfo.variantColumnIndexMap;
    if (variantColumnIndexMap.isEmpty()) {
      return Collections.emptyMap();
    }
    final int varColumnSize = variantColumnIndexMap.size();
    final List<Integer> variantColumnIndices = new ArrayList<>(varColumnSize);
    for (int i = 0; i < varColumnSize; i++) {
      variantColumnIndices.add(i);
    }
    final Pair<Map<String, Binary>, List<TSDataType>> cached =
        TableDeviceSchemaCache.getInstance()
            .getAttributeAndVariantType(
                database,
                deviceID,
                attributeAndVariantInfo.hasAttributeColumn,
                variantColumnIndices);
    final List<TSDataType> variantTypes = Objects.isNull(cached) ? null : cached.getRight();
    final Map<String, TSDataType> result = new HashMap<>(varColumnSize);
    for (final Map.Entry<String, Integer> entry : variantColumnIndexMap.entrySet()) {
      final TSDataType boundType =
          Objects.nonNull(variantTypes) && entry.getValue() < variantTypes.size()
              ? variantTypes.get(entry.getValue())
              : null;
      result.put(entry.getKey(), Objects.isNull(boundType) ? TSDataType.UNKNOWN : boundType);
    }
    return result;
  }

  public static List<ColumnHeader> getDeviceColumnHeaderList(
      final String database, final String tableName, final List<String> attributeColumns) {
    final TsTable table = DataNodeTableCache.getInstance().getTable(database, tableName);
    return Objects.isNull(attributeColumns)
        ? table.getColumnList().stream()
            .filter(
                columnSchema ->
                    columnSchema.getColumnCategory().equals(TsTableColumnCategory.TAG)
                        || columnSchema.getColumnCategory().equals(TsTableColumnCategory.ATTRIBUTE))
            .map(
                columnSchema ->
                    new ColumnHeader(columnSchema.getColumnName(), columnSchema.getDataType()))
            .collect(Collectors.toList())
        : Stream.concat(
                table.getColumnList().stream()
                    .filter(
                        columnSchema ->
                            columnSchema.getColumnCategory().equals(TsTableColumnCategory.TAG)),
                attributeColumns.stream().map(table::getColumnSchema))
            .map(
                columnSchema ->
                    new ColumnHeader(columnSchema.getColumnName(), columnSchema.getDataType()))
            .collect(Collectors.toList());
  }

  public abstract DatasetHeader getDataSetHeader();

  public abstract TsBlock getTsBlock(final Analysis analysis);

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE + ramBytesUsedForCommonFields();
  }

  @Override
  protected long ramBytesUsedForCommonFields() {
    long size = super.ramBytesUsedForCommonFields();
    if (results != null) {
      size += RamUsageEstimator.shallowSizeOf(results);
      for (ShowDevicesResult result : results) {
        size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(result);
      }
    }
    return size;
  }
}
