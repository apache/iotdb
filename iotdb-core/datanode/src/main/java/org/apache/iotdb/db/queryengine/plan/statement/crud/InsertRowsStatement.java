/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.statement.crud;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ISchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.InsertRows;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.StatementVisitor;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateDetailContainer;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.NotImplementedException;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class InsertRowsStatement extends InsertBaseStatement {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(InsertRowsStatement.class);

  /** the InsertRowsStatement list */
  private List<InsertRowStatement> insertRowStatementList;

  private List<InsertRowStatement> schemaValidatedRowStatementList;

  /**
   * Whether every row of this statement targets the same table and carries the same column set.
   * Only producers that build all rows from a single (table, column) definition set this, e.g. a
   * parsed {@code INSERT INTO <table> ... VALUES ...}. It stays {@code false} by default so that a
   * statement assembled from multiple sources (pipe batches, data type conversions, splits) is
   * analysed row by row and no target table is skipped.
   */
  private boolean uniformTargets;

  public InsertRowsStatement() {
    super();
    statementType = StatementType.BATCH_INSERT_ROWS;
  }

  @Override
  public List<PartialPath> getDevicePaths() {
    List<PartialPath> partialPaths = new ArrayList<>();
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      partialPaths.add(insertRowStatement.devicePath);
    }
    return partialPaths;
  }

  public List<String[]> getMeasurementsList() {
    List<String[]> measurementsList = new ArrayList<>();
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      measurementsList.add(insertRowStatement.measurements);
    }
    return measurementsList;
  }

  public List<TSDataType[]> getDataTypesList() {
    List<TSDataType[]> dataTypesList = new ArrayList<>();
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      dataTypesList.add(insertRowStatement.dataTypes);
    }
    return dataTypesList;
  }

  public List<Boolean> getAlignedList() {
    List<Boolean> alignedList = new ArrayList<>();
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      alignedList.add(insertRowStatement.isAligned);
    }
    return alignedList;
  }

  public List<InsertRowStatement> getInsertRowStatementList() {
    return insertRowStatementList;
  }

  public void setInsertRowStatementList(List<InsertRowStatement> insertRowStatementList) {
    this.insertRowStatementList = insertRowStatementList;
  }

  @Override
  protected Object captureSchemaValidationStateAdditional() {
    final List<InsertBaseStatement.SchemaValidationState> childStates =
        insertRowStatementList == null
            ? null
            : insertRowStatementList.stream()
                .map(InsertBaseStatement::captureSchemaValidationState)
                .collect(Collectors.toList());
    final List<InsertRowStatement> schemaValidatedRows =
        schemaValidatedRowStatementList == null
            ? null
            : new ArrayList<>(schemaValidatedRowStatementList);
    return new SchemaValidationStateAdditional(
        insertRowStatementList == null ? null : new ArrayList<>(insertRowStatementList),
        childStates,
        schemaValidatedRows,
        uniformTargets);
  }

  @Override
  protected void restoreSchemaValidationStateAdditional(final Object state) {
    final SchemaValidationStateAdditional additionalState = (SchemaValidationStateAdditional) state;
    insertRowStatementList =
        additionalState.insertRowStatementList == null
            ? null
            : new ArrayList<>(additionalState.insertRowStatementList);
    if (insertRowStatementList != null && additionalState.childStates != null) {
      for (int i = 0; i < insertRowStatementList.size(); i++) {
        insertRowStatementList
            .get(i)
            .restoreSchemaValidationState(additionalState.childStates.get(i));
      }
    }
    schemaValidatedRowStatementList =
        additionalState.schemaValidatedRowStatementList == null
            ? null
            : new ArrayList<>(additionalState.schemaValidatedRowStatementList);
    uniformTargets = additionalState.uniformTargets;
  }

  private static final class SchemaValidationStateAdditional {
    private final List<InsertRowStatement> insertRowStatementList;
    private final List<InsertBaseStatement.SchemaValidationState> childStates;
    private final List<InsertRowStatement> schemaValidatedRowStatementList;
    private final boolean uniformTargets;

    private SchemaValidationStateAdditional(
        final List<InsertRowStatement> insertRowStatementList,
        final List<InsertBaseStatement.SchemaValidationState> childStates,
        final List<InsertRowStatement> schemaValidatedRowStatementList,
        final boolean uniformTargets) {
      this.insertRowStatementList = insertRowStatementList;
      this.childStates = childStates;
      this.schemaValidatedRowStatementList = schemaValidatedRowStatementList;
      this.uniformTargets = uniformTargets;
    }
  }

  public boolean isUniformTargets() {
    return uniformTargets;
  }

  public void setUniformTargets(final boolean uniformTargets) {
    this.uniformTargets = uniformTargets;
  }

  @Override
  public boolean isEmpty() {
    return insertRowStatementList.isEmpty();
  }

  @Override
  public <R, C> R accept(StatementVisitor<R, C> visitor, C context) {
    return visitor.visitInsertRows(this, context);
  }

  @Override
  public List<PartialPath> getPaths() {
    List<PartialPath> result = new ArrayList<>();
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      result.addAll(insertRowStatement.getPaths());
    }
    return result;
  }

  @Override
  public Stream<PartialPath> getPathsStream() {
    return insertRowStatementList.stream().flatMap(InsertRowStatement::getPathsStream);
  }

  @Override
  public Stream<PartialPath> getDevicePathsStream() {
    return insertRowStatementList.stream().map(InsertRowStatement::getDevicePath);
  }

  @Override
  public ISchemaValidation getSchemaValidation() {
    throw new UnsupportedOperationException();
  }

  @Override
  public List<ISchemaValidation> getSchemaValidationList() {
    return insertRowStatementList.stream()
        .map(InsertRowStatement::getSchemaValidation)
        .collect(Collectors.toList());
  }

  @Override
  public void updateAfterSchemaValidation(MPPQueryContext context) throws QueryProcessException {
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      insertRowStatement.updateAfterSchemaValidation(context);
    }
    // Table schema validation can remove rows without valid fields. Keep their failures for
    // reporting.
    schemaValidatedRowStatementList = insertRowStatementList;
  }

  private Stream<InsertRowStatement> getRowsForFailureReporting() {
    final List<InsertRowStatement> rows =
        schemaValidatedRowStatementList == null
            ? insertRowStatementList
            : schemaValidatedRowStatementList;
    return rows == null ? Stream.empty() : rows.stream();
  }

  @Override
  public boolean hasFailedMeasurements() {
    return getRowsForFailureReporting().anyMatch(InsertBaseStatement::hasFailedMeasurements);
  }

  @Override
  public int getFailedMeasurementNumber() {
    return getRowsForFailureReporting()
        .mapToInt(InsertBaseStatement::getFailedMeasurementNumber)
        .sum();
  }

  @Override
  public List<String> getFailedMeasurements() {
    return getRowsForFailureReporting()
        .flatMap(statement -> statement.getFailedMeasurements().stream())
        .collect(Collectors.toList());
  }

  @Override
  public List<Exception> getFailedExceptions() {
    return getRowsForFailureReporting()
        .flatMap(statement -> statement.getFailedExceptions().stream())
        .collect(Collectors.toList());
  }

  @Override
  public List<String> getFailedMessages() {
    return getRowsForFailureReporting()
        .flatMap(statement -> statement.getFailedMessages().stream())
        .collect(Collectors.toList());
  }

  @Override
  protected boolean checkAndCastDataType(int columnIndex, TSDataType dataType) {
    return false;
  }

  @Override
  public void semanticCheck() {
    for (InsertRowStatement insertRowStatement : insertRowStatementList) {
      insertRowStatement.semanticCheck();
    }
  }

  @Override
  public long getMinTime() {
    throw new NotImplementedException();
  }

  @Override
  public Object getFirstValueOfIndex(int index) {
    throw new NotImplementedException();
  }

  @Override
  public InsertBaseStatement removeLogicalView() {
    List<InsertRowStatement> mergedList = new ArrayList<>();
    boolean needSplit = false;
    for (InsertRowStatement child : this.insertRowStatementList) {
      List<InsertRowStatement> childSplitResult = child.getSplitList();
      needSplit = needSplit || child.isNeedSplit();
      mergedList.addAll(childSplitResult);
    }
    if (!needSplit) {
      return this;
    }
    InsertRowsStatement splitResult = new InsertRowsStatement();
    splitResult.setInsertRowStatementList(mergedList);
    return splitResult;
  }

  public List<Object[]> getDeviceIdListNoTableName() {
    return insertRowStatementList.stream()
        .map(
            s -> {
              Object[] segments = s.getTableDeviceID().getSegments();
              return Arrays.copyOfRange(segments, 1, segments.length);
            })
        .collect(Collectors.toList());
  }

  @TableModel
  @Override
  public void toLowerCase() {
    insertRowStatementList.forEach(InsertRowStatement::toLowerCase);
  }

  @TableModel
  @Override
  public void toLowerCaseForDevicePath() {
    insertRowStatementList.forEach(InsertRowStatement::toLowerCaseForDevicePath);
  }

  @Override
  protected long calculateBytesUsed() {
    return INSTANCE_SIZE
        + (Objects.nonNull(insertRowStatementList)
            ? UpdateDetailContainer.LIST_SIZE
                + RamUsageEstimator.alignObjectSize(
                    RamUsageEstimator.NUM_BYTES_ARRAY_HEADER
                        + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF
                            * insertRowStatementList.size())
                + insertRowStatementList.stream()
                    .mapToLong(InsertRowStatement::ramBytesUsed)
                    .reduce(0L, Long::sum)
            : 0);
  }

  @Override
  @TableModel
  public Optional<String> getDatabaseName() {
    Optional<String> database = Optional.empty();
    for (InsertRowStatement rowStatement : insertRowStatementList) {
      Optional<String> childDatabaseName = rowStatement.getDatabaseName();
      if (childDatabaseName.isPresent()
          && database.isPresent()
          && !Objects.equals(childDatabaseName.get(), database.get())) {
        throw new SemanticException(
            DataNodeQueryMessages
                .CANNOT_INSERT_INTO_MULTIPLE_DATABASES_WITHIN_ONE_STATEMENT_PLEASE_SPLIT_THEM_MANUALLY);
      }

      database = childDatabaseName;
    }
    return database;
  }

  @TableModel
  @Override
  public Statement toRelationalStatement(MPPQueryContext context) {
    return new InsertRows(this, context);
  }

  @Override
  public void removeAttributeColumns() {
    subRemoveAttributeColumns(Collections.emptyList());
  }

  @Override
  protected void subRemoveAttributeColumns(List<Integer> columnsToKeep) {
    insertRowStatementList.forEach(InsertBaseStatement::removeAttributeColumns);
  }

  @Override
  public String getPipeLoggingString() {
    if (Objects.isNull(insertRowStatementList) || insertRowStatementList.isEmpty()) {
      return "InsertRowsStatement{rowCount=0}";
    }

    final int rowCount = insertRowStatementList.size();
    return "InsertRowsStatement{"
        + "rowCount="
        + rowCount
        + ", firstRow="
        + insertRowStatementList.get(0).getPipeLoggingString()
        + (rowCount > 1
            ? ", lastRow=" + insertRowStatementList.get(rowCount - 1).getPipeLoggingString()
            : "")
        + '}';
  }

  @Override
  public String toString() {
    return "InsertRowsStatement{" + "insertRowStatementList=" + insertRowStatementList + '}';
  }
}
