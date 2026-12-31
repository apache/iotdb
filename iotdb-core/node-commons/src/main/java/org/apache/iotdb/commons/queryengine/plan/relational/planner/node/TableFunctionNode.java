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

package org.apache.iotdb.commons.queryengine.plan.relational.planner.node;

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.ICoreQueryPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.IPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.process.MultiChildProcessNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.DataOrganizationSpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.udf.api.relational.table.TableFunctionHandle;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class TableFunctionNode extends MultiChildProcessNode {

  private final String name;
  private final TableFunctionHandle tableFunctionHandle;
  private final List<Symbol> properOutputs;
  private final List<TableArgumentProperties> tableArgumentProperties;

  public TableFunctionNode(
      PlanNodeId id,
      String name,
      TableFunctionHandle tableFunctionHandle,
      List<Symbol> properOutputs,
      List<PlanNode> children,
      List<TableArgumentProperties> tableArgumentProperties) {
    super(id, children);
    this.name = requireNonNull(name, QueryMessages.EXCEPTION_NAME_IS_NULL_C8B35959);
    this.tableFunctionHandle = tableFunctionHandle;
    this.properOutputs = ImmutableList.copyOf(properOutputs);
    this.tableArgumentProperties = ImmutableList.copyOf(tableArgumentProperties);
  }

  public TableFunctionNode(
      PlanNodeId id,
      String name,
      TableFunctionHandle tableFunctionHandle,
      List<Symbol> properOutputs,
      List<TableArgumentProperties> tableArgumentProperties) {
    super(id);
    this.name = requireNonNull(name, QueryMessages.EXCEPTION_NAME_IS_NULL_C8B35959);
    this.tableFunctionHandle = tableFunctionHandle;
    this.properOutputs = ImmutableList.copyOf(properOutputs);
    this.tableArgumentProperties = ImmutableList.copyOf(tableArgumentProperties);
  }

  public String getName() {
    return name;
  }

  public TableFunctionHandle getTableFunctionHandle() {
    return tableFunctionHandle;
  }

  public List<Symbol> getProperOutputs() {
    return properOutputs;
  }

  public List<TableArgumentProperties> getTableArgumentProperties() {
    return tableArgumentProperties;
  }

  @Override
  public PlanNode clone() {
    return new TableFunctionNode(
        id, name, tableFunctionHandle, properOutputs, tableArgumentProperties);
  }

  @Override
  public List<Symbol> getOutputSymbols() {
    ImmutableList.Builder<Symbol> symbols = ImmutableList.builder();
    symbols.addAll(properOutputs);
    tableArgumentProperties.stream()
        .map(TableArgumentProperties::getPassThroughSpecification)
        .map(PassThroughSpecification::getColumns)
        .flatMap(Collection::stream)
        .map(PassThroughColumn::getSymbol)
        .forEach(symbols::add);
    return symbols.build();
  }

  @Override
  public List<String> getOutputColumnNames() {
    ImmutableList.Builder<String> symbols = ImmutableList.builder();
    symbols.addAll(properOutputs.stream().map(Symbol::getName).collect(Collectors.toList()));
    tableArgumentProperties.stream()
        .map(TableArgumentProperties::getPassThroughSpecification)
        .map(PassThroughSpecification::getColumns)
        .flatMap(Collection::stream)
        .map(PassThroughColumn::getSymbol)
        .map(Symbol::getName)
        .forEach(symbols::add);
    return symbols.build();
  }

  @Override
  public PlanNode replaceChildren(List<PlanNode> newSources) {
    checkArgument(
        children.size() == newSources.size(),
        QueryMessages.EXCEPTION_WRONG_NUMBER_OF_NEW_CHILDREN_817AF800);
    return new TableFunctionNode(
        getPlanNodeId(),
        name,
        tableFunctionHandle,
        properOutputs,
        newSources,
        tableArgumentProperties);
  }

  @Override
  protected void serializeAttributes(ByteBuffer byteBuffer) {
    throw unsupportedSerialization();
  }

  @Override
  protected void serializeAttributes(DataOutputStream stream) throws IOException {
    throw unsupportedSerialization();
  }

  public static TableFunctionNode deserialize(ByteBuffer byteBuffer) {
    throw unsupportedSerialization();
  }

  private static UnsupportedOperationException unsupportedSerialization() {
    return new UnsupportedOperationException(
        QueryMessages
            .EXCEPTION_LOGICAL_PLAN_NODE_ARG_MUST_BE_REWRITTEN_AS_ARG_BEFORE_SERIALIZATION_F8C080FA
            .formatted(
                TableFunctionNode.class.getSimpleName(),
                TableFunctionProcessorNode.class.getSimpleName()));
  }

  @Override
  public <R, C> R accept(IPlanVisitor<R, C> visitor, C context) {
    return ((ICoreQueryPlanVisitor<R, C>) visitor).visitTableFunction(this, context);
  }

  public static class TableArgumentProperties {
    private final String argumentName;
    private final boolean rowSemantics;
    private final PassThroughSpecification passThroughSpecification;
    private final List<Symbol> requiredColumns;
    private final Optional<DataOrganizationSpecification> dataOrganizationSpecification;
    private final boolean requireRecordSnapshot;

    public TableArgumentProperties(
        String argumentName,
        boolean rowSemantics,
        PassThroughSpecification passThroughSpecification,
        List<Symbol> requiredColumns,
        Optional<DataOrganizationSpecification> dataOrganizationSpecification,
        boolean requireRecordSnapshot) {
      this.argumentName =
          requireNonNull(argumentName, QueryMessages.EXCEPTION_ARGUMENTNAME_IS_NULL_7F8F665F);
      this.rowSemantics = rowSemantics;
      this.passThroughSpecification =
          requireNonNull(
              passThroughSpecification,
              QueryMessages.EXCEPTION_PASSTHROUGHSPECIFICATION_IS_NULL_2B48FE41);
      this.requiredColumns = ImmutableList.copyOf(requiredColumns);
      this.dataOrganizationSpecification =
          requireNonNull(
              dataOrganizationSpecification,
              QueryMessages.EXCEPTION_SPECIFICATION_IS_NULL_BB4AA029);
      this.requireRecordSnapshot = requireRecordSnapshot;
    }

    public String getArgumentName() {
      return argumentName;
    }

    public List<Symbol> getRequiredColumns() {
      return requiredColumns;
    }

    public boolean isRowSemantics() {
      return rowSemantics;
    }

    public PassThroughSpecification getPassThroughSpecification() {
      return passThroughSpecification;
    }

    public Optional<DataOrganizationSpecification> getDataOrganizationSpecification() {
      return dataOrganizationSpecification;
    }

    public boolean isRequireRecordSnapshot() {
      return requireRecordSnapshot;
    }
  }

  public static class PassThroughSpecification {
    private final boolean declaredAsPassThrough;
    private final List<PassThroughColumn> columns;

    public PassThroughSpecification(
        boolean declaredAsPassThrough, List<PassThroughColumn> columns) {

      if (!declaredAsPassThrough
          && !columns.stream().allMatch(PassThroughColumn::isPartitioningColumn)) {
        throw new IllegalArgumentException(QueryMessages.NON_PARTITIONING_PASS_THROUGH);
      }
      this.columns = ImmutableList.copyOf(columns);
      this.declaredAsPassThrough = declaredAsPassThrough;
    }

    public boolean isDeclaredAsPassThrough() {
      return declaredAsPassThrough;
    }

    public List<PassThroughColumn> getColumns() {
      return columns;
    }

    public void serialize(DataOutputStream stream) throws IOException {
      ReadWriteIOUtils.write(declaredAsPassThrough, stream);
      ReadWriteIOUtils.write(columns.size(), stream);
      for (PassThroughColumn column : columns) {
        ReadWriteIOUtils.write(column.isPartitioningColumn, stream);
        Symbol.serialize(column.getSymbol(), stream);
      }
    }

    public void serialize(ByteBuffer buffer) {
      ReadWriteIOUtils.write(declaredAsPassThrough, buffer);
      ReadWriteIOUtils.write(columns.size(), buffer);
      for (PassThroughColumn column : columns) {
        ReadWriteIOUtils.write(column.isPartitioningColumn, buffer);
        Symbol.serialize(column.getSymbol(), buffer);
      }
    }

    public static PassThroughSpecification deserialize(ByteBuffer byteBuffer) {
      boolean declaredAsPassThrough = ReadWriteIOUtils.readBoolean(byteBuffer);
      int size = ReadWriteIOUtils.readInt(byteBuffer);
      ImmutableList.Builder<PassThroughColumn> columns = ImmutableList.builder();
      for (int i = 0; i < size; i++) {
        boolean isPartitioningColumn = ReadWriteIOUtils.readBoolean(byteBuffer);
        Symbol symbol = Symbol.deserialize(byteBuffer);
        columns.add(new PassThroughColumn(symbol, isPartitioningColumn));
      }
      return new PassThroughSpecification(declaredAsPassThrough, columns.build());
    }
  }

  public static class PassThroughColumn {
    private final Symbol symbol;
    private final boolean isPartitioningColumn;

    public PassThroughColumn(Symbol symbol, boolean isPartitioningColumn) {
      this.symbol = requireNonNull(symbol, QueryMessages.EXCEPTION_SYMBOL_IS_NULL_AE539B31);
      this.isPartitioningColumn = isPartitioningColumn;
    }

    public Symbol getSymbol() {
      return symbol;
    }

    public boolean isPartitioningColumn() {
      return isPartitioningColumn;
    }
  }
}
