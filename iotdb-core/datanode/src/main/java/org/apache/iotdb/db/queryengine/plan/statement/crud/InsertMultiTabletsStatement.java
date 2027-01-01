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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ISchemaValidation;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.StatementVisitor;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateDetailContainer;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.NotImplementedException;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class InsertMultiTabletsStatement extends InsertBaseStatement {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(InsertMultiTabletsStatement.class);

  /** The {@link InsertTabletStatement} list */
  List<InsertTabletStatement> insertTabletStatementList;

  public InsertMultiTabletsStatement() {
    super();
    statementType = StatementType.MULTI_BATCH_INSERT;
  }

  public List<InsertTabletStatement> getInsertTabletStatementList() {
    return insertTabletStatementList;
  }

  public void setInsertTabletStatementList(List<InsertTabletStatement> insertTabletStatementList) {
    this.insertTabletStatementList = insertTabletStatementList;
  }

  @Override
  protected Object captureSchemaValidationStateAdditional() {
    final List<InsertBaseStatement.SchemaValidationState> childStates =
        insertTabletStatementList == null
            ? null
            : insertTabletStatementList.stream()
                .map(InsertBaseStatement::captureSchemaValidationState)
                .collect(Collectors.toList());
    return new SchemaValidationStateAdditional(
        insertTabletStatementList == null ? null : new ArrayList<>(insertTabletStatementList),
        childStates);
  }

  @Override
  protected void restoreSchemaValidationStateAdditional(final Object state) {
    final SchemaValidationStateAdditional additionalState = (SchemaValidationStateAdditional) state;
    insertTabletStatementList =
        additionalState.insertTabletStatementList == null
            ? null
            : new ArrayList<>(additionalState.insertTabletStatementList);
    if (insertTabletStatementList != null && additionalState.childStates != null) {
      for (int i = 0; i < insertTabletStatementList.size(); i++) {
        insertTabletStatementList
            .get(i)
            .restoreSchemaValidationState(additionalState.childStates.get(i));
      }
    }
  }

  private static final class SchemaValidationStateAdditional {
    private final List<InsertTabletStatement> insertTabletStatementList;
    private final List<InsertBaseStatement.SchemaValidationState> childStates;

    private SchemaValidationStateAdditional(
        final List<InsertTabletStatement> insertTabletStatementList,
        final List<InsertBaseStatement.SchemaValidationState> childStates) {
      this.insertTabletStatementList = insertTabletStatementList;
      this.childStates = childStates;
    }
  }

  @Override
  public List<PartialPath> getDevicePaths() {
    List<PartialPath> partialPaths = new ArrayList<>();
    for (InsertTabletStatement insertTabletStatement : insertTabletStatementList) {
      partialPaths.add(insertTabletStatement.devicePath);
    }
    return partialPaths;
  }

  public List<String[]> getMeasurementsList() {
    List<String[]> measurementsList = new ArrayList<>();
    for (InsertTabletStatement insertTabletStatement : insertTabletStatementList) {
      measurementsList.add(insertTabletStatement.measurements);
    }
    return measurementsList;
  }

  @Override
  public boolean isEmpty() {
    return insertTabletStatementList.isEmpty();
  }

  @Override
  public <R, C> R accept(StatementVisitor<R, C> visitor, C context) {
    return visitor.visitInsertMultiTablets(this, context);
  }

  @Override
  public List<PartialPath> getPaths() {
    List<PartialPath> result = new ArrayList<>();
    for (InsertTabletStatement insertTabletStatement : insertTabletStatementList) {
      result.addAll(insertTabletStatement.getPaths());
    }
    return result;
  }

  @Override
  public Stream<PartialPath> getPathsStream() {
    return insertTabletStatementList.stream().flatMap(InsertTabletStatement::getPathsStream);
  }

  @Override
  public Stream<PartialPath> getDevicePathsStream() {
    return insertTabletStatementList.stream().map(InsertTabletStatement::getDevicePath);
  }

  @Override
  public ISchemaValidation getSchemaValidation() {
    throw new UnsupportedOperationException();
  }

  @Override
  public List<ISchemaValidation> getSchemaValidationList() {
    return insertTabletStatementList.stream()
        .map(InsertTabletStatement::getSchemaValidation)
        .collect(Collectors.toList());
  }

  @Override
  public boolean hasFailedMeasurements() {
    return insertTabletStatementList != null
        && insertTabletStatementList.stream().anyMatch(InsertBaseStatement::hasFailedMeasurements);
  }

  @Override
  public int getFailedMeasurementNumber() {
    return insertTabletStatementList == null
        ? 0
        : insertTabletStatementList.stream()
            .mapToInt(InsertBaseStatement::getFailedMeasurementNumber)
            .sum();
  }

  @Override
  public List<String> getFailedMeasurements() {
    return insertTabletStatementList == null
        ? Collections.emptyList()
        : insertTabletStatementList.stream()
            .flatMap(statement -> statement.getFailedMeasurements().stream())
            .collect(Collectors.toList());
  }

  @Override
  public List<Exception> getFailedExceptions() {
    return insertTabletStatementList == null
        ? Collections.emptyList()
        : insertTabletStatementList.stream()
            .flatMap(statement -> statement.getFailedExceptions().stream())
            .collect(Collectors.toList());
  }

  @Override
  public List<String> getFailedMessages() {
    return insertTabletStatementList == null
        ? Collections.emptyList()
        : insertTabletStatementList.stream()
            .flatMap(statement -> statement.getFailedMessages().stream())
            .collect(Collectors.toList());
  }

  @Override
  protected boolean checkAndCastDataType(int columnIndex, TSDataType dataType) {
    return false;
  }

  @Override
  public void semanticCheck() {
    for (InsertTabletStatement insertTabletStatement : insertTabletStatementList) {
      insertTabletStatement.semanticCheck();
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
    List<InsertTabletStatement> mergedList = new ArrayList<>();
    boolean needSplit = false;
    for (InsertTabletStatement child : this.insertTabletStatementList) {
      List<InsertTabletStatement> childSplitResult = child.getSplitList();
      needSplit = needSplit || child.isNeedSplit();
      mergedList.addAll(childSplitResult);
    }
    if (!needSplit) {
      return this;
    }
    InsertMultiTabletsStatement splitResult = new InsertMultiTabletsStatement();
    splitResult.setInsertTabletStatementList(mergedList);
    return splitResult;
  }

  @TableModel
  @Override
  public void toLowerCase() {
    insertTabletStatementList.forEach(InsertTabletStatement::toLowerCase);
  }

  @TableModel
  @Override
  public void toLowerCaseForDevicePath() {
    insertTabletStatementList.forEach(InsertTabletStatement::toLowerCaseForDevicePath);
  }

  @Override
  protected long calculateBytesUsed() {
    return INSTANCE_SIZE
        + (Objects.nonNull(insertTabletStatementList)
            ? UpdateDetailContainer.LIST_SIZE
                + insertTabletStatementList.stream()
                    .mapToLong(InsertTabletStatement::calculateBytesUsed)
                    .reduce(0L, Long::sum)
            : 0);
  }

  @Override
  @TableModel
  public Optional<String> getDatabaseName() {
    Optional<String> database = Optional.empty();
    for (InsertTabletStatement insertTabletStatement : insertTabletStatementList) {
      Optional<String> childDatabaseName = insertTabletStatement.getDatabaseName();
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

  @Override
  public void removeAttributeColumns() {
    subRemoveAttributeColumns(Collections.emptyList());
  }

  @Override
  protected void subRemoveAttributeColumns(List<Integer> columnsToKeep) {
    insertTabletStatementList.forEach(InsertBaseStatement::removeAttributeColumns);
  }

  @Override
  public String toString() {
    final int size = CommonDescriptor.getInstance().getConfig().getPathLogMaxSize();
    return "InsertMultiTabletsStatement{"
        + "insertTabletStatementList="
        + (Objects.nonNull(insertTabletStatementList) && insertTabletStatementList.size() > size
            ? "(Partial) " + insertTabletStatementList.subList(0, size)
            : insertTabletStatementList)
        + '}';
  }
}
