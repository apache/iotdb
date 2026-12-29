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

package org.apache.iotdb.commons.schema.table;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.runtime.SchemaExecutionException;
import org.apache.iotdb.commons.i18n.CommonMessages;
import org.apache.iotdb.commons.i18n.SchemaMessages;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchemaUtil;
import org.apache.iotdb.commons.utils.CommonDateTimeUtils;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import javax.annotation.concurrent.ThreadSafe;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.apache.iotdb.commons.conf.IoTDBConstant.TTL_INFINITE;

@ThreadSafe
public class TsTable {

  public static final String TIME_COLUMN_NAME = "time";
  public static final String COMMENT_KEY = "__comment";
  public static final String TTL_PROPERTY = "ttl";
  // No column property key is supported yet.
  public static final Set<String> COLUMN_ALLOWED_PROPERTIES = Collections.emptySet();
  public static final String NEED_LAST_CACHE_PROPERTY = "need_last_cache";
  public static final String AUTO_SYNC_SCHEMA = "auto_sync_schema";
  public static final Set<String> TABLE_ALLOWED_PROPERTIES =
      Collections.unmodifiableSet(
          new HashSet<>(Arrays.asList(TTL_PROPERTY, NEED_LAST_CACHE_PROPERTY)));
  private static final String OBJECT_STRING_ERROR =
      SchemaMessages
          .MESSAGE_WHEN_THERE_ARE_OBJECT_FIELDS_THE_ARG_ARG_SHALL_NOT_BE_OR_CONTAIN_BBFCE31D;
  protected String tableName;

  private final Map<String, TsTableColumnSchema> columnSchemaMap = new LinkedHashMap<>();
  private final Map<String, Integer> tagColumnIndexMap = new HashMap<>();

  private final ReadWriteLock readWriteLock = new ReentrantReadWriteLock();

  /**
   * Global sequence generator providing unique, monotonically increasing IDs across all instances.
   * Initialized to -1 to ensure the first ID is 0.
   */
  private static final AtomicLong GLOBAL_SEQUENCE = new AtomicLong(-1);

  private final transient Long creationId = GLOBAL_SEQUENCE.getAndIncrement();
  private final transient AtomicLong instanceVersion = new AtomicLong(0L);

  private final transient AtomicBoolean isNotWrite = new AtomicBoolean(true);
  private final AtomicReference<Pair<Long, List<TsTableColumnSchema>>> tagColumnSchemas =
      new AtomicReference<>();

  private Map<String, String> props = null;

  // Cache, avoid string parsing
  private transient long ttlValue = Long.MIN_VALUE;
  private transient Boolean needLastCache = null;
  private transient int tagNums = 0;
  private transient int fieldNum = 0;
  // Cached ATTRIBUTE/VARIANT column info. Column mutations invalidate the whole value so callers
  // can avoid rescanning the schema on each use.
  private transient volatile AttributeAndVariantInfo columnInfo = null;

  // Initiated during creation and never changed the reference
  private transient TsTableColumnSchema timeColumnSchema;

  public enum TsTableMarker {

    // do not use the -2 as the marker, reserve for writable view
    NON_COMMIT_TABLE_MARKER(-1),
    PRE_DELETE_TABLE_MARKER(-3);

    private final int type;

    TsTableMarker(int type) {
      this.type = type;
    }

    public int getType() {
      return type;
    }
  }

  public TsTable(final String tableName) {
    this.tableName = tableName;
  }

  // This interface is used by InformationSchema table, so time column is not necessary
  public TsTable(String tableName, ImmutableList<TsTableColumnSchema> columnSchemas) {
    this.tableName = tableName;
    columnSchemas.forEach(
        columnSchema -> {
          columnSchemaMap.put(columnSchema.getColumnName(), columnSchema);
          if (columnSchema instanceof TimeColumnSchema) {
            timeColumnSchema = columnSchema;
          }
        });
  }

  public TsTable(TsTable origin) {
    origin.readWriteLock.readLock().lock();
    try {
      this.tableName = origin.tableName;
      origin.columnSchemaMap.forEach((col, schema) -> this.columnSchemaMap.put(col, schema.copy()));
      this.tagColumnIndexMap.putAll(origin.tagColumnIndexMap);
      this.props = origin.props == null ? null : new HashMap<>(origin.props);
      this.ttlValue = origin.ttlValue;
      this.tagNums = origin.tagNums;
      this.fieldNum = origin.fieldNum;
    } finally {
      origin.readWriteLock.readLock().unlock();
    }
  }

  public String getTableName() {
    return tableName;
  }

  /**
   * Get column schema with optimistic lock for fast reads. This method uses a lock-free fast path
   * when there's no concurrent write operation, significantly improving read performance.
   *
   * @param columnName the column name to query
   * @return the column schema, or null if not found
   */
  public TsTableColumnSchema getColumnSchema(final String columnName) {
    final long versionBefore = instanceVersion.get();
    final TsTableColumnSchema result = columnSchemaMap.get(columnName);
    if (isNotWrite.get() && instanceVersion.get() == versionBefore) {
      return result;
    }

    // Slow path: write in progress or version changed, acquire read lock
    readWriteLock.readLock().lock();
    try {
      return columnSchemaMap.get(columnName);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public static class AttributeAndVariantInfo {

    public final boolean hasAttributeColumn;
    // VARIANT column name -> its index among the VARIANT columns in table column order. The index
    // is the position used to access the per-device variant column cache.
    public final Map<String, Integer> variantColumnIndexMap;
    // Version of this table when the info was read. Null only for the synthetic "table absent"
    // value returned by callers when the table does not exist.
    public final Pair<Long, Long> tableVersion;

    public AttributeAndVariantInfo(
        final boolean hasAttributeColumn,
        final Map<String, Integer> variantColumnIndexMap,
        final Pair<Long, Long> tableVersion) {
      this.hasAttributeColumn = hasAttributeColumn;
      this.variantColumnIndexMap = variantColumnIndexMap;
      this.tableVersion = tableVersion;
    }
  }

  /**
   * Collects whether this table has an ATTRIBUTE column and the VARIANT column name-to-index
   * mapping in one scan, caching the result as one immutable value until its schema changes.
   *
   * @return whether the table has an ATTRIBUTE column and the index of each VARIANT column
   */
  public AttributeAndVariantInfo getAttributeAndVariantColumnInfo() {
    final long versionBefore = instanceVersion.get();
    final AttributeAndVariantInfo cached = columnInfo;
    if (cached != null && isNotWrite.get() && instanceVersion.get() == versionBefore) {
      return cached;
    }

    readWriteLock.readLock().lock();
    try {
      if (columnInfo != null) {
        return columnInfo;
      }
      boolean hasAttributeColumn = false;
      final LinkedHashMap<String, Integer> variantColumnIndexMap = new LinkedHashMap<>();
      for (final Map.Entry<String, TsTableColumnSchema> entry : columnSchemaMap.entrySet()) {
        final TsTableColumnSchema columnSchema = entry.getValue();
        if (TsTableColumnCategory.ATTRIBUTE.equals(columnSchema.getColumnCategory())) {
          hasAttributeColumn = true;
        }
        if (TSDataType.VARIANT.equals(columnSchema.getDataType())) {
          variantColumnIndexMap.put(entry.getKey(), variantColumnIndexMap.size());
        }
      }
      columnInfo =
          new AttributeAndVariantInfo(
              hasAttributeColumn,
              variantColumnIndexMap.isEmpty()
                  ? Collections.emptyMap()
                  : Collections.unmodifiableMap(variantColumnIndexMap),
              getInstanceVersion());
      return columnInfo;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  /** Drops the cached ATTRIBUTE/VARIANT column info so that it is rebuilt on the next access. */
  public void invalidateAttributeAndVariantColumnInfo() {
    columnInfo = null;
  }

  // No need to acquire lock, because the time column is fixed after table creation
  // And the inner name is protected by the volatile keyword
  public TsTableColumnSchema getTimeColumnSchema() {
    if (Objects.isNull(timeColumnSchema)) {
      timeColumnSchema =
          columnSchemaMap.values().stream()
              .filter(column -> column instanceof TimeColumnSchema)
              .findFirst()
              .orElse(null);
    }
    return timeColumnSchema;
  }

  /**
   * Execute a write operation with optimistic lock support. This method handles the write flag and
   * version increment automatically.
   *
   * @param writeOperation the write operation to execute
   */
  private void executeWrite(Runnable writeOperation) {
    readWriteLock.writeLock().lock();
    isNotWrite.set(false);
    try {
      // Any write may change column schemas, so invalidate the cached column info unconditionally.
      columnInfo = null;
      writeOperation.run();
    } finally {
      instanceVersion.incrementAndGet();
      isNotWrite.set(true);
      readWriteLock.writeLock().unlock();
    }
  }

  public int getTagColumnOrdinal(final String columnName) {
    readWriteLock.readLock().lock();
    try {
      return tagColumnIndexMap.getOrDefault(columnName.toLowerCase(), -1);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public List<TsTableColumnSchema> getTagColumnSchemaList() {
    Pair<Long, List<TsTableColumnSchema>> VersionAndTagColumnSchemas = tagColumnSchemas.get();
    if (VersionAndTagColumnSchemas != null
        && isNotWrite.get()
        && VersionAndTagColumnSchemas.getLeft() == instanceVersion.get()) {
      return VersionAndTagColumnSchemas.getRight();
    }

    readWriteLock.readLock().lock();
    try {
      List<TsTableColumnSchema> tagColumnSchemaList = new ArrayList<>(tagColumnIndexMap.size());
      for (final TsTableColumnSchema columnSchema : columnSchemaMap.values()) {
        if (TsTableColumnCategory.TAG.equals(columnSchema.getColumnCategory())) {
          tagColumnSchemaList.add(columnSchema);
        }
      }
      VersionAndTagColumnSchemas = new Pair<>(instanceVersion.get(), tagColumnSchemaList);
      return tagColumnSchemaList;
    } finally {
      tagColumnSchemas.set(VersionAndTagColumnSchemas);
      readWriteLock.readLock().unlock();
    }
  }

  // Currently only supports device view
  public void renameTable(final String newName) {
    executeWrite(() -> tableName = newName);
  }

  public void addColumnSchema(final TsTableColumnSchema columnSchema) {
    executeWrite(
        () -> {
          columnSchemaMap.put(columnSchema.getColumnName(), columnSchema);
          if (columnSchema.getColumnCategory().equals(TsTableColumnCategory.TAG)) {
            tagNums++;
            tagColumnIndexMap.put(columnSchema.getColumnName(), tagNums - 1);
          } else if (columnSchema.getColumnCategory().equals(TsTableColumnCategory.FIELD)) {
            fieldNum++;
          }
        });
  }

  public void renameColumnSchema(final String oldName, final String newName) {
    executeWrite(() -> renameColumnSchemaInternal(oldName, newName));
  }

  protected void renameColumnSchemaInternal(final String oldName, final String newName) {
    if (Objects.equals(oldName, newName)
        || !columnSchemaMap.containsKey(oldName) && columnSchemaMap.containsKey(newName)) {
      return;
    }

    final TsTableColumnSchema schema = columnSchemaMap.remove(oldName);
    if (Objects.isNull(schema)) {
      return;
    }

    final Map<String, String> oldProps = schema.getProps();
    oldProps.computeIfAbsent(TreeViewSchema.ORIGINAL_NAME, k -> schema.getColumnName());
    schema.setColumnName(newName);
    columnSchemaMap.put(newName, schema);

    if (TsTableColumnCategory.TAG.equals(schema.getColumnCategory())) {
      final Integer ordinal = tagColumnIndexMap.remove(oldName);
      if (Objects.nonNull(ordinal)) {
        tagColumnIndexMap.put(newName, ordinal);
      }
    }
  }

  public void removeColumnSchema(final String columnName) {
    executeWrite(
        () -> {
          final TsTableColumnSchema columnSchema = columnSchemaMap.get(columnName);
          if (columnSchema != null
              && columnSchema.getColumnCategory().equals(TsTableColumnCategory.TAG)) {
            throw new SchemaExecutionException(
                SchemaMessages.CANNOT_REMOVE_TAG_COLUMN + columnName);
          } else if (columnSchema != null) {
            columnSchemaMap.remove(columnName);
            if (columnSchema.getColumnCategory().equals(TsTableColumnCategory.FIELD)) {
              fieldNum--;
            }
          }
        });
  }

  public int getColumnNum() {
    readWriteLock.readLock().lock();
    try {
      return columnSchemaMap.size();
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public int getTagNum() {
    readWriteLock.readLock().lock();
    try {
      return tagNums;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public int getFieldNum() {
    readWriteLock.readLock().lock();
    try {
      return fieldNum;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public List<TsTableColumnSchema> getColumnList() {
    readWriteLock.readLock().lock();
    try {
      return new ArrayList<>(columnSchemaMap.values());
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  // This shall only be called on DataNode, where the tsTable is replaced completely thus an old
  // cache won't pollute the newest value
  public long getCachedTableTTL() {
    // Cache for performance
    if (ttlValue < 0) {
      ttlValue = getTableTTL();
    }
    return ttlValue;
  }

  public long getTableTTL() {
    final Optional<String> ttl = getPropValue(TTL_PROPERTY);
    return ttl.isPresent() && !ttl.get().equalsIgnoreCase(TTL_INFINITE)
        ? CommonDateTimeUtils.convertMilliTimeWithPrecision(
            Long.parseLong(ttl.get()),
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision())
        : Long.MAX_VALUE;
  }

  public boolean getCachedNeedLastCache() {
    if (needLastCache == null) {
      needLastCache =
          getPropValue(NEED_LAST_CACHE_PROPERTY).map(Boolean::parseBoolean).orElse(true);
    }
    return needLastCache;
  }

  public Map<String, String> getProps() {
    readWriteLock.readLock().lock();
    try {
      return props;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public Pair<Long, Long> getInstanceVersion() {
    return new Pair<>(creationId, instanceVersion.get());
  }

  public boolean containsPropWithoutLock(final String propKey) {
    return props != null && props.containsKey(propKey);
  }

  public Optional<String> getPropValue(final String propKey) {
    readWriteLock.readLock().lock();
    try {
      return props != null && props.containsKey(propKey)
          ? Optional.of(props.get(propKey))
          : Optional.empty();
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public void addProp(final String key, final String value) {
    executeWrite(
        () -> {
          if (props == null) {
            props = new HashMap<>();
          }
          props.put(key, value);
          invalidateCachedPropValue(key);
        });
  }

  public void removeProp(final String key) {
    executeWrite(
        () -> {
          if (props == null) {
            return;
          }
          props.remove(key);
          invalidateCachedPropValue(key);
        });
  }

  private void invalidateCachedPropValue(final String key) {
    if (TTL_PROPERTY.equals(key)) {
      ttlValue = Long.MIN_VALUE;
    } else if (NEED_LAST_CACHE_PROPERTY.equals(key)) {
      needLastCache = null;
    }
  }

  public void serialize(final OutputStream stream) throws IOException {
    ReadWriteIOUtils.write(tableName, stream);
    ReadWriteIOUtils.write(columnSchemaMap.size(), stream);
    for (final TsTableColumnSchema columnSchema : columnSchemaMap.values()) {
      TsTableColumnSchemaUtil.serialize(columnSchema, stream);
    }
    ReadWriteIOUtils.write(props, stream);
  }

  public static TsTable deserialize(final InputStream inputStream) throws IOException {
    final String name = ReadWriteIOUtils.readString(inputStream);
    final int columnNum = ReadWriteIOUtils.readInt(inputStream);
    if (columnNum == TsTableMarker.NON_COMMIT_TABLE_MARKER.getType()) {
      return new NonCommittableTsTable(name);
    }
    if (columnNum == TsTableMarker.PRE_DELETE_TABLE_MARKER.getType()) {
      return new PreDeleteTsTable(name);
    }
    final TsTable table = new TsTable(name);
    for (int i = 0; i < columnNum; i++) {
      table.addColumnSchema(TsTableColumnSchemaUtil.deserialize(inputStream));
    }
    table.props = ReadWriteIOUtils.readMap(inputStream);
    return table;
  }

  public static TsTable deserialize(final ByteBuffer buffer) {
    final String name = ReadWriteIOUtils.readString(buffer);
    final int columnNum = ReadWriteIOUtils.readInt(buffer);
    if (columnNum == TsTableMarker.NON_COMMIT_TABLE_MARKER.getType()) {
      return new NonCommittableTsTable(name);
    }
    if (columnNum == TsTableMarker.PRE_DELETE_TABLE_MARKER.getType()) {
      return new PreDeleteTsTable(name);
    }
    final TsTable table = new TsTable(name);
    for (int i = 0; i < columnNum; i++) {
      table.addColumnSchema(TsTableColumnSchemaUtil.deserialize(buffer));
    }
    table.props = ReadWriteIOUtils.readMap(buffer);
    return table;
  }

  public void setProps(Map<String, String> props) {
    executeWrite(() -> this.props = props);
  }

  public void checkTableNameAndObjectNames4Object() throws MetadataException {
    throw new MetadataException(CommonMessages.OBJECT_TYPE_COLUMN_NOT_SUPPORTED);
  }

  @Override
  public boolean equals(Object o) {
    return super.equals(o);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tableName);
  }

  @Override
  public String toString() {
    return "TsTable{"
        + "tableName='"
        + tableName
        + '\''
        + ", columnSchemaMap="
        + columnSchemaMap
        + ", props="
        + props
        + '}';
  }
}
