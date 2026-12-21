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

package org.apache.iotdb.db.queryengine.plan.relational.planner;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.analyzer.NodeRef;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.AllColumns;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Parameter;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.PivotRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Select;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SelectItem;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SingleColumn;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.With;
import org.apache.iotdb.commons.queryengine.utils.cte.CteDataStore;
import org.apache.iotdb.db.exception.query.QueryTimeoutRuntimeException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.PivotInputStore;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.QueryExecution;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.memory.NotThreadSafeMemoryReservationManager;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.PivotInputPreparer;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.RelationType;
import org.apache.iotdb.db.queryengine.plan.relational.sql.util.QueryUtil;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.annotations.VisibleForTesting;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.DateUtils;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

/** Discovers dynamic ON values while buffering the *same* input used by the final aggregation. */
public final class CoordinatorPivotInputPreparer implements PivotInputPreparer {
  private static final long PIVOT_VALUE_MAP_ENTRY_OVERHEAD = 64L;
  private static final long PIVOT_VALUE_EXPRESSION_OVERHEAD = 128L;

  public static final CoordinatorPivotInputPreparer INSTANCE = new CoordinatorPivotInputPreparer();

  @Override
  public void prepare(
      PivotRelation pivot,
      With with,
      List<Integer> projection,
      RelationType inputType,
      MPPQueryContext context,
      SessionInfo session,
      List<Expression> parameters,
      Map<NodeRef<Parameter>, Expression> lookup) {
    List<SelectItem> items = buildDiscoverySelectItems(pivot, projection, inputType);
    Query source = QueryUtil.simpleQuery(new Select(false, items), pivot.getInput());
    Query query =
        with == null
            ? source
            : new Query(
                Optional.of(with),
                source.getQueryBody(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                source.getTz());
    Coordinator coordinator = Coordinator.getInstance();
    coordinator.registerPivotDiscovery(context);
    SessionManager sessions = SessionManager.getInstance();
    long queryId = sessions.requestQueryId();
    CteDataStore store = null;
    // Front-end reservations are automatically released when Coordinator returns. Keep the
    // materialized input in its own reservation until the owning query releases its store.
    NotThreadSafeMemoryReservationManager reservation =
        new NotThreadSafeMemoryReservationManager(
            context.getQueryId(), PivotInputStore.class.getName());
    reservation.setHighestPriority(context.needSetHighestPriority());
    Throwable failure = null;
    try {
      context.checkTimeOut();
      long remainingTimeOut =
          context.getTimeOut() - (System.currentTimeMillis() - context.getStartTime());
      if (remainingTimeOut <= 0) {
        throw new QueryTimeoutRuntimeException(
            context.getStartTime(), System.currentTimeMillis(), context.getTimeOut());
      }
      ExecutionResult result =
          coordinator.executeForTableModel(
              query,
              new org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser(),
              sessions.getCurrSession(),
              queryId,
              session,
              DataNodeQueryMessages.MESSAGE_DISCOVER_DYNAMIC_PIVOT_INPUT_5EBD15BB,
              LocalExecutionPlanner.getInstance().metadata,
              context.getCteQueries(),
              context.getPivotInputStores(),
              MPPQueryContext.ExplainType.NONE,
              context.getExplainOutputFormat(),
              remainingTimeOut,
              false,
              context.isDebug(),
              context.isVerbose(),
              context,
              parameters,
              lookup);
      if (result.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new IoTDBRuntimeException(result.status);
      }
      QueryExecution execution = (QueryExecution) coordinator.getQueryExecution(queryId);
      DatasetHeader header = execution.getDatasetHeader();
      List<String> columns = header.getRespColumns();
      int originalCount = columns.size() - pivot.getOnItems().size();
      if (originalCount != projection.size()) {
        throw new SemanticException(
            DataNodeQueryMessages.EXCEPTION_DYNAMIC_PIVOT_INPUT_SCHEMA_CHANGED_6A26E6B0);
      }
      List<Integer> mapping = header.getColumnIndex2TsBlockColumnIndexList();
      if (mapping == null) {
        mapping = IntStream.range(0, columns.size()).boxed().toList();
      }
      List<String> inputColumnNames = new ArrayList<>(columns.subList(0, originalCount));
      store =
          new CteDataStore(
              CteMaterializer.getTableSchema(header, "__pivot_input"),
              mapping,
              CommonDescriptor.getInstance().getConfig().getPivotInputBufferSizeInBytes(),
              CommonDescriptor.getInstance().getConfig().getPivotInputMaxRows());
      List<Map<String, PivotRelation.Value>> values = new ArrayList<>();
      PivotValueReader[] readers = new PivotValueReader[pivot.getOnItems().size()];
      for (PivotRelation.OnItem on : pivot.getOnItems()) {
        if (on.values().isEmpty()) {
          int index = values.size();
          TSDataType type = header.getRespDataTypes().get(originalCount + index);
          readers[index] = PIVOT_VALUE_READER_SERVICE.call(Type.fromTsDataType(type));
        }
        values.add(on.values().isPresent() ? null : new LinkedHashMap<>());
      }
      while (execution.hasNextResult()) {
        context.checkTimeOut();
        Optional<TsBlock> batch;
        try {
          batch = execution.getBatchResult();
        } catch (org.apache.iotdb.commons.exception.IoTDBException e) {
          throw new IoTDBRuntimeException(e.getMessage(), e, e.getErrorCode());
        }
        if (batch.isEmpty() || batch.get().isEmpty()) {
          continue;
        }
        TsBlock block = batch.get();
        CteDataStore.AddResult added = store.tryAddTsBlock(block);
        if (added != CteDataStore.AddResult.SUCCESS) {
          throw new IoTDBRuntimeException(
              added == CteDataStore.AddResult.BYTES_EXCEEDED
                  ? DataNodeQueryMessages
                      .EXCEPTION_DYNAMIC_PIVOT_INPUT_EXCEEDS_PIVOT_INPUT_BUFFER_SIZE_IN_BYTES_9E2FA334
                  : DataNodeQueryMessages
                      .EXCEPTION_DYNAMIC_PIVOT_INPUT_EXCEEDS_PIVOT_INPUT_MAX_ROWS_BC1F0F40,
              TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH.getStatusCode(),
              true);
        }
        reservation.reserveMemoryCumulatively(block.getRetainedSizeInBytes());
        for (int i = 0; i < values.size(); i++) {
          if (values.get(i) == null) {
            continue;
          }
          Column column = block.getColumn(mapping.get(originalCount + i));
          PivotValueReader reader = readers[i];
          Map<String, PivotRelation.Value> discoveredValues = values.get(i);
          for (int row = 0; row < block.getPositionCount(); row++) {
            if (!column.isNull(row)) {
              PivotRelation.Value value = reader.read(column, row);
              String key = value.alias().map(Identifier::getValue).orElse("");
              if (!discoveredValues.containsKey(key)) {
                long valueBytes =
                    PIVOT_VALUE_MAP_ENTRY_OVERHEAD
                        + PIVOT_VALUE_EXPRESSION_OVERHEAD
                        + 2L * key.length();
                if (!store.tryReserveExtraBytes(valueBytes)) {
                  throw new IoTDBRuntimeException(
                      DataNodeQueryMessages
                          .EXCEPTION_DYNAMIC_PIVOT_INPUT_EXCEEDS_PIVOT_INPUT_BUFFER_SIZE_IN_BYTES_9E2FA334,
                      TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH.getStatusCode(),
                      true);
                }
                reservation.reserveMemoryCumulatively(valueBytes);
                discoveredValues.put(key, value);
              }
            }
          }
        }
      }
      List<List<PivotRelation.Value>> discovered = new ArrayList<>();
      for (Map<String, PivotRelation.Value> set : values) {
        discovered.add(
            set == null
                ? List.of()
                : set.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey(Comparator.naturalOrder()))
                    .map(Map.Entry::getValue)
                    .toList());
      }
      reservation.reserveMemoryImmediately();
      context.addPivotInputStore(
          pivot, new PivotInputStore(store, discovered, inputColumnNames, projection, reservation));
    } catch (RuntimeException | Error t) {
      failure = t;
      if (store != null) {
        store.clear();
      }
      reservation.releaseAllReservedMemory();
      throw t;
    } finally {
      coordinator.cleanupQueryExecution(queryId, (org.apache.thrift.TBase<?, ?>) null, failure);
    }
  }

  // Resolved ordinals keep anonymous columns and avoid projecting type names from CAST.
  static List<SelectItem> buildDiscoverySelectItems(
      PivotRelation pivot, List<Integer> projection, RelationType inputType) {
    List<SelectItem> items = new ArrayList<>();
    if (pivot.getGroupBy().isPresent() && pivot.getInput() instanceof Table) {
      for (int fieldIndex : projection) {
        items.add(
            new SingleColumn(
                new Identifier(inputType.getFieldByIndex(fieldIndex).getName().orElseThrow())));
      }
    } else {
      items.add(new AllColumns());
    }
    for (int i = 0; i < pivot.getOnItems().size(); i++) {
      items.add(
          new SingleColumn(
              pivot.getOnItems().get(i).expression(), new Identifier("__pivot_on_" + i)));
    }
    return items;
  }

  @FunctionalInterface
  private interface PivotValueReader {
    PivotRelation.Value read(Column column, int row);
  }

  private static final TypeService<PivotValueReader> PIVOT_VALUE_READER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN ->
                (column, row) -> {
                  String name = Boolean.toString(column.getBoolean(row));
                  return pivotValue(name, new BooleanLiteral(name));
                };
            case INT32 -> (column, row) -> integerValue(column.getInt(row));
            case INT64, TIMESTAMP -> (column, row) -> integerValue(column.getLong(row));
            case FLOAT ->
                (column, row) -> {
                  float value = column.getFloat(row);
                  String name = Float.toString(value == 0 ? 0f : value);
                  return pivotValue(
                      name,
                      Float.isFinite(value) ? new DoubleLiteral(name) : new StringLiteral(name));
                };
            case DOUBLE ->
                (column, row) -> {
                  double value = column.getDouble(row);
                  String name = Double.toString(value == 0 ? 0d : value);
                  return pivotValue(
                      name,
                      Double.isFinite(value) ? new DoubleLiteral(name) : new StringLiteral(name));
                };
            case DATE ->
                (column, row) ->
                    stringValue(DateUtils.parseIntToLocalDate(column.getInt(row)).toString());
            case TEXT, STRING ->
                (column, row) ->
                    stringValue(column.getBinary(row).getStringValue(TSFileConfig.STRING_CHARSET));
            case BLOB, OBJECT, VARIANT, ROW, UNKNOWN, VECTOR ->
                (column, row) -> {
                  throw new SemanticException(
                      DataNodeQueryMessages
                          .EXCEPTION_DYNAMIC_PIVOT_ON_TYPE_IS_NOT_SUPPORTED_A8F057D9);
                };
          };

  @VisibleForTesting
  static PivotRelation.Value valueOf(Column column, int row, TSDataType type) {
    return PIVOT_VALUE_READER_SERVICE.call(Type.fromTsDataType(type)).read(column, row);
  }

  private static PivotRelation.Value integerValue(long value) {
    String name = Long.toString(value);
    return pivotValue(name, new LongLiteral(name));
  }

  private static PivotRelation.Value stringValue(String name) {
    return pivotValue(name, new StringLiteral(name));
  }

  private static PivotRelation.Value pivotValue(String name, Expression literal) {
    return new PivotRelation.Value(
        literal, name.isEmpty() ? Optional.empty() : Optional.of(new Identifier(name)));
  }
}
