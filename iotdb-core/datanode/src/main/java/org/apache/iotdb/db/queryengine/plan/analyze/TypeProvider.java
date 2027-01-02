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

package org.apache.iotdb.db.queryengine.plan.analyze;

import org.apache.iotdb.commons.queryengine.plan.analyze.ITableTypeProvider;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.utils.TypeUtil;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.db.queryengine.plan.expression.leaf.TimestampOperand.TIMESTAMP_EXPRESSION_STRING;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class TypeProvider implements ITableTypeProvider {

  private final Map<String, TSDataType> treeModelTypeMap;

  private TemplatedInfo templatedInfo;

  public TypeProvider() {
    this.treeModelTypeMap = new HashMap<>();
  }

  public TypeProvider(Map<String, TSDataType> treeModelTypeMap, TemplatedInfo templatedInfo) {
    this.treeModelTypeMap = treeModelTypeMap;
    this.templatedInfo = templatedInfo;
    // The type of TimeStampOperand is INT64
    this.treeModelTypeMap.putIfAbsent(TIMESTAMP_EXPRESSION_STRING, TSDataType.INT64);
    this.tableModelTypes = null;
  }

  public TSDataType getTreeModelType(String symbol) {
    TSDataType type = treeModelTypeMap.get(symbol);
    if (templatedInfo == null || type != null) {
      return type;
    }
    IMeasurementSchema schema = templatedInfo.getSchemaMap().get(symbol);
    return schema == null ? null : schema.getType();
  }

  public void setTreeModelType(String symbol, TSDataType dataType) {
    // DataType of NullOperand is null, we needn't put it into TypeProvider
    if (dataType != null) {
      this.treeModelTypeMap.put(symbol, dataType);
    }
  }

  public Map<String, TSDataType> getTreeModelTypeMap() {
    return this.treeModelTypeMap;
  }

  public void setTemplatedInfo(TemplatedInfo templatedInfo) {
    this.templatedInfo = templatedInfo;
  }

  public TemplatedInfo getTemplatedInfo() {
    return this.templatedInfo;
  }

  // ----------------------used for relational model----------------------------

  private Map<Symbol, Type> tableModelTypes = new HashMap<>();

  // Symbols whose physical column is a variant column (row-level types preserved): scan output
  // symbols of VARIANT columns and aliases of them. Their declared type in {@link
  // #tableModelTypes} may be the refined superType while the output column stays VARIANT.
  //
  // On the BE the declared type drives value reading (widening getters) and comparison / hashing
  // keys, while the physical type drives output column building: a marked symbol gets
  // TSDataType.VARIANT (TableOperatorGenerator.getOutputDataType), an unmarked one its declared
  // type. A pass-through projection keeps the mark; a computed expression does not.
  //
  // e.g. v refined to INT64 (INT32 / INT64 values mixed), "SELECT v, v + 1 FROM t": the output
  // column of v is VARIANT (the scanned VariantColumn passes through untouched, keeping each
  // row's type tag), while v + 1 is an INT64 column computed through getLong.
  // Lazily created: most providers (every tree-model query, every SymbolAllocator view) have none.
  private Set<Symbol> variantColumnSymbols = Collections.emptySet();

  // Leading int of the optional variant column mark extension in the wire format. A provider
  // without marks writes no extension, so the reader peeks for this marker (a value that cannot be
  // the start of the following plan node) before reading a count.
  private static final int VARIANT_COLUMN_SYMBOLS_MARKER = 0x5641524E;

  public static TypeProvider viewOf(Map<Symbol, Type> types) {
    return new TypeProvider(types);
  }

  public static TypeProvider copyOf(Map<Symbol, Type> types) {
    return new TypeProvider(ImmutableMap.copyOf(types));
  }

  public static TypeProvider empty() {
    return new TypeProvider(ImmutableMap.of());
  }

  public TypeProvider(Map<Symbol, Type> tableModelTypes) {
    this.tableModelTypes = tableModelTypes;

    this.treeModelTypeMap = null;
  }

  public TypeProvider(
      Map<String, TSDataType> treeModelTypeMap,
      TemplatedInfo templatedInfo,
      Map<Symbol, Type> tableModelTypes) {
    this.treeModelTypeMap = treeModelTypeMap;
    this.templatedInfo = templatedInfo;

    this.tableModelTypes = tableModelTypes;
  }

  public Type getTableModelType(Symbol symbol) {
    requireNonNull(symbol, DataNodeQueryMessages.EXCEPTION_SYMBOL_IS_NULL_AE539B31);

    Type type = tableModelTypes.get(symbol);
    checkArgument(
        type != null,
        DataNodeQueryMessages
            .EXCEPTION_NO_TYPE_FOUND_FOR_SYMBOL_QUOTE_ARG_QUOTE_IN_TYPEPROVIDER_F4DD9DF7,
        symbol);

    return type;
  }

  public boolean isSymbolExist(Symbol symbol) {
    return tableModelTypes.containsKey(symbol);
  }

  public void putTableModelType(Symbol symbol, Type type) {
    requireNonNull(symbol, DataNodeQueryMessages.EXCEPTION_SYMBOL_IS_NULL_AE539B31);

    tableModelTypes.put(symbol, type);
  }

  public Map<Symbol, Type> allTableModelTypes() {
    // types may be a HashMap, so creating an ImmutableMap here would add extra cost when allTypes
    // gets called frequently
    return Collections.unmodifiableMap(tableModelTypes);
  }

  public void setTableModelTypes(Map<Symbol, Type> tableModelTypes) {
    this.tableModelTypes = tableModelTypes;
  }

  public void putVariantColumnSymbol(Symbol symbol) {
    if (variantColumnSymbols.isEmpty()) {
      variantColumnSymbols = new HashSet<>();
    }
    variantColumnSymbols.add(symbol);
  }

  /**
   * Clears the variant column mark of a symbol whose column is no longer a physical variant column
   * above the current operator (e.g. a GROUP BY key materialized to its refined superType).
   */
  public void removeVariantColumnSymbol(Symbol symbol) {
    if (!variantColumnSymbols.isEmpty()) {
      variantColumnSymbols.remove(symbol);
    }
  }

  @Override
  public boolean isVariantColumnSymbol(Symbol symbol) {
    return variantColumnSymbols.contains(symbol);
  }

  public void serialize(ByteBuffer byteBuffer) {
    ReadWriteIOUtils.write(treeModelTypeMap.size(), byteBuffer);
    for (Map.Entry<String, TSDataType> entry : treeModelTypeMap.entrySet()) {
      ReadWriteIOUtils.write(entry.getKey(), byteBuffer);
      ReadWriteIOUtils.write(entry.getValue().ordinal(), byteBuffer);
    }

    if (templatedInfo == null) {
      ReadWriteIOUtils.write((byte) 0, byteBuffer);
    } else {
      ReadWriteIOUtils.write((byte) 1, byteBuffer);
      templatedInfo.serialize(byteBuffer);
    }

    if (tableModelTypes == null) {
      ReadWriteIOUtils.write((byte) 0, byteBuffer);
    } else {
      ReadWriteIOUtils.write(tableModelTypes.size(), byteBuffer);
      for (Map.Entry<Symbol, Type> entry : tableModelTypes.entrySet()) {
        ReadWriteIOUtils.write(entry.getKey().getName(), byteBuffer);
        TypeUtil.serialize(entry.getValue(), byteBuffer);
      }
    }

    writeVariantColumnSymbols(byteBuffer);
  }

  public void serialize(DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(treeModelTypeMap == null ? 0 : treeModelTypeMap.size(), stream);
    if (treeModelTypeMap != null) {
      for (Map.Entry<String, TSDataType> entry : treeModelTypeMap.entrySet()) {
        ReadWriteIOUtils.write(entry.getKey(), stream);
        ReadWriteIOUtils.write(entry.getValue().ordinal(), stream);
      }
    }

    if (templatedInfo == null) {
      ReadWriteIOUtils.write((byte) 0, stream);
    } else {
      ReadWriteIOUtils.write((byte) 1, stream);
      templatedInfo.serialize(stream);
    }

    if (tableModelTypes == null) {
      ReadWriteIOUtils.write((byte) 0, stream);
    } else {
      ReadWriteIOUtils.write((byte) 1, stream);
      ReadWriteIOUtils.write(tableModelTypes.size(), stream);
      for (Map.Entry<Symbol, Type> entry : tableModelTypes.entrySet()) {
        ReadWriteIOUtils.write(entry.getKey().getName(), stream);
        TypeUtil.serialize(entry.getValue(), stream);
      }
    }

    if (!variantColumnSymbols.isEmpty()) {
      ReadWriteIOUtils.write(VARIANT_COLUMN_SYMBOLS_MARKER, stream);
      ReadWriteIOUtils.write(variantColumnSymbols.size(), stream);
      for (Symbol symbol : variantColumnSymbols) {
        ReadWriteIOUtils.write(symbol.getName(), stream);
      }
    }
  }

  /**
   * Writes the variant column mark extension only when it is non-empty: a provider without marks
   * keeps the original layout so older readers stay compatible. The marker lets a reader tell
   * whether a count follows, because the plan node serialization starts right after the provider.
   */
  private void writeVariantColumnSymbols(ByteBuffer byteBuffer) {
    if (variantColumnSymbols.isEmpty()) {
      return;
    }
    ReadWriteIOUtils.write(VARIANT_COLUMN_SYMBOLS_MARKER, byteBuffer);
    ReadWriteIOUtils.write(variantColumnSymbols.size(), byteBuffer);
    for (Symbol symbol : variantColumnSymbols) {
      ReadWriteIOUtils.write(symbol.getName(), byteBuffer);
    }
  }

  public static TypeProvider deserialize(ByteBuffer byteBuffer) {
    int mapSize = ReadWriteIOUtils.readInt(byteBuffer);
    Map<String, TSDataType> typeMap = new HashMap<>(mapSize);
    while (mapSize > 0) {
      typeMap.put(
          ReadWriteIOUtils.readString(byteBuffer),
          TSDataType.values()[ReadWriteIOUtils.readInt(byteBuffer)]);
      mapSize--;
    }

    TemplatedInfo templatedInfo = null;
    byte hasTemplatedInfo = ReadWriteIOUtils.readByte(byteBuffer);
    if (hasTemplatedInfo == 1) {
      templatedInfo = TemplatedInfo.deserialize(byteBuffer);
    }

    Map<Symbol, Type> tableModelTypes = null;
    byte hasTableModelTypes = ReadWriteIOUtils.readByte(byteBuffer);
    if (hasTableModelTypes == 1) {
      mapSize = ReadWriteIOUtils.readInt(byteBuffer);
      tableModelTypes = new HashMap<>(mapSize);
      while (mapSize > 0) {
        tableModelTypes.put(
            new Symbol(ReadWriteIOUtils.readString(byteBuffer)), TypeUtil.deserialize(byteBuffer));
        mapSize--;
      }
    }

    TypeProvider typeProvider = new TypeProvider(typeMap, templatedInfo, tableModelTypes);
    // the extension is present only when the marker follows; fragments serialized before the
    // extension existed (or without any marked symbol) continue with the plan node bytes
    int position = byteBuffer.position();
    if (byteBuffer.remaining() >= Integer.BYTES
        && byteBuffer.getInt(position) == VARIANT_COLUMN_SYMBOLS_MARKER) {
      byteBuffer.position(position + Integer.BYTES);
      int variantCount = ReadWriteIOUtils.readInt(byteBuffer);
      while (variantCount > 0) {
        typeProvider.putVariantColumnSymbol(new Symbol(ReadWriteIOUtils.readString(byteBuffer)));
        variantCount--;
      }
    }
    return typeProvider;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    TypeProvider that = (TypeProvider) o;
    return Objects.equals(treeModelTypeMap, that.treeModelTypeMap);
  }

  @Override
  public int hashCode() {
    return Objects.hash(treeModelTypeMap);
  }
}
