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

package org.apache.iotdb.db.pipe.sink.payload.evolvable.request;

import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.IoTDBSinkRequestVersion;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertBaseStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertMultiTabletsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

public class PipeTransferTabletBatchReqV2 extends TPipeTransferReq {

  private static final int BATCH_REQUEST_COUNT_SERIALIZED_SIZE =
      Integer.BYTES // legacy binary request count
          + Integer.BYTES // insert node request count
          + Integer.BYTES; // raw tablet request count

  private final transient List<PipeTransferTabletInsertNodeReqV2> insertNodeReqs =
      new ArrayList<>();
  private final transient List<PipeTransferTabletRawReqV2> tabletReqs = new ArrayList<>();
  private transient ByteBuffer rawTabletBuffer;
  private transient int rawTabletCount;
  private transient TabletStringInternPool rawTabletStringInternPool;
  private transient ByteBuffer bodyForEquality;

  private PipeTransferTabletBatchReqV2() {
    // Empty constructor
  }

  public List<InsertBaseStatement> constructStatements() {
    final List<InsertBaseStatement> statements =
        new ArrayList<>(insertNodeReqs.size() + tabletReqs.size());
    forEachStatement(statements::add);
    return statements;
  }

  public void forEachStatement(final Consumer<InsertBaseStatement> statementConsumer) {
    // Keep permission checks, schema validation, and redirect metadata scoped to one table.
    final Map<String, Map<String, List<InsertRowStatement>>>
        tableModelDatabaseInsertRowStatementMap = new LinkedHashMap<>();
    final Map<String, List<InsertRowStatement>> treeModelDatabaseInsertRowStatementMap =
        new LinkedHashMap<>();
    final Map<String, List<InsertTabletStatement>> treeModelDatabaseInsertTabletStatementMap =
        new LinkedHashMap<>();
    final List<InsertTabletStatement> tableModelInsertTabletStatements = new ArrayList<>();

    final List<InsertBaseStatement> insertNodeStatements = new ArrayList<>(insertNodeReqs.size());
    for (final PipeTransferTabletInsertNodeReqV2 insertNodeReq : insertNodeReqs) {
      insertNodeStatements.add(insertNodeReq.constructStatement());
    }

    for (int i = 0; i < insertNodeReqs.size(); ++i) {
      final PipeTransferTabletInsertNodeReqV2 insertNodeReq = insertNodeReqs.get(i);
      final InsertBaseStatement statement = insertNodeStatements.get(i);
      if (statement.isEmpty()) {
        continue;
      }
      if (statement.isWriteToTable()) {
        if (statement instanceof InsertRowStatement) {
          addTableModelInsertRowStatement(
              tableModelDatabaseInsertRowStatementMap, (InsertRowStatement) statement);
        } else if (statement instanceof InsertTabletStatement) {
          tableModelInsertTabletStatements.add((InsertTabletStatement) statement);
        } else if (statement instanceof InsertRowsStatement) {
          for (final InsertRowStatement insertRowStatement :
              ((InsertRowsStatement) statement).getInsertRowStatementList()) {
            addTableModelInsertRowStatement(
                tableModelDatabaseInsertRowStatementMap, insertRowStatement);
          }
        } else {
          throw new UnsupportedOperationException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_UNKNOWN_INSERTBASESTATEMENT_S_CONSTRUCTED_FROM_PIPETRANSFERTABLETBINARYREQV2_06D274D2,
                  insertNodeReq));
        }
        continue;
      }
      if (statement instanceof InsertRowStatement) {
        treeModelDatabaseInsertRowStatementMap
            .computeIfAbsent(statement.getDatabaseName().orElse(null), k -> new ArrayList<>())
            .add((InsertRowStatement) statement);
      } else if (statement instanceof InsertTabletStatement) {
        treeModelDatabaseInsertTabletStatementMap
            .computeIfAbsent(statement.getDatabaseName().orElse(null), k -> new ArrayList<>())
            .add((InsertTabletStatement) statement);
      } else if (statement instanceof InsertRowsStatement) {
        for (final InsertRowStatement insertRowStatement :
            ((InsertRowsStatement) statement).getInsertRowStatementList()) {
          treeModelDatabaseInsertRowStatementMap
              .computeIfAbsent(
                  insertRowStatement.getDatabaseName().orElse(null), k -> new ArrayList<>())
              .add(insertRowStatement);
        }
      } else {
        throw new UnsupportedOperationException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_UNKNOWN_INSERTBASESTATEMENT_S_CONSTRUCTED_FROM_PIPETRANSFERTABLETINSERTNODEREQV2_16F399B6,
                statement));
      }
    }

    forEachRawTabletReq(
        tabletReq -> {
          final InsertTabletStatement statement = tabletReq.constructStatement();
          if (statement.isEmpty()) {
            return;
          }
          if (statement.isWriteToTable()) {
            tableModelInsertTabletStatements.add(statement);
            return;
          }
          treeModelDatabaseInsertTabletStatementMap
              .computeIfAbsent(statement.getDatabaseName().orElse(null), k -> new ArrayList<>())
              .add(statement);
        });

    final List<InsertBaseStatement> treeModelStatements = new ArrayList<>();
    addTreeModelInsertRowsStatements(treeModelStatements, treeModelDatabaseInsertRowStatementMap);
    addTreeModelInsertTabletsStatements(
        treeModelStatements, treeModelDatabaseInsertTabletStatementMap);

    final List<InsertRowsStatement> tableModelInsertRowStatements = new ArrayList<>();
    for (final Map.Entry<String, Map<String, List<InsertRowStatement>>> insertRows :
        tableModelDatabaseInsertRowStatementMap.entrySet()) {
      for (final Map.Entry<String, List<InsertRowStatement>> tableInsertRows :
          insertRows.getValue().entrySet()) {
        final InsertRowsStatement statement = new InsertRowsStatement();
        statement.setWriteToTable(true);
        statement.setDatabaseName(insertRows.getKey());
        statement.setInsertRowStatementList(tableInsertRows.getValue());
        // Rows merged into this batch share the table but may come from different source inserts
        // with different column sets, so the statement is intentionally left non-uniform and
        // analysis traverses every row.
        tableModelInsertRowStatements.add(statement);
      }
    }

    tableModelInsertTabletStatements.forEach(statementConsumer);
    treeModelStatements.forEach(statementConsumer);
    tableModelInsertRowStatements.forEach(statementConsumer);
  }

  private void forEachRawTabletReq(final Consumer<PipeTransferTabletRawReqV2> consumer) {
    tabletReqs.forEach(consumer);
    if (rawTabletBuffer == null || rawTabletCount <= 0) {
      return;
    }

    final ByteBuffer buffer = rawTabletBuffer.duplicate();
    for (int tabletIndex = 0; tabletIndex < rawTabletCount; ++tabletIndex) {
      consumer.accept(
          PipeTransferTabletRawReqV2.toTPipeTransferRawReq(buffer, rawTabletStringInternPool));
    }
  }

  private void materializeRawTabletReqs() {
    if (rawTabletBuffer == null || rawTabletCount <= 0) {
      return;
    }

    final ByteBuffer buffer = rawTabletBuffer.duplicate();
    for (int tabletIndex = 0; tabletIndex < rawTabletCount; ++tabletIndex) {
      tabletReqs.add(
          PipeTransferTabletRawReqV2.toTPipeTransferRawReq(buffer, rawTabletStringInternPool));
    }
    rawTabletBuffer = null;
    rawTabletCount = 0;
    rawTabletStringInternPool = null;
  }

  private static void addTableModelInsertRowStatement(
      final Map<String, Map<String, List<InsertRowStatement>>> databaseInsertRowStatementMap,
      final InsertRowStatement insertRowStatement) {
    databaseInsertRowStatementMap
        .computeIfAbsent(insertRowStatement.getDatabaseName().get(), k -> new LinkedHashMap<>())
        .computeIfAbsent(insertRowStatement.getTableName(), k -> new ArrayList<>())
        .add(insertRowStatement);
  }

  private void addTreeModelInsertRowsStatements(
      final List<InsertBaseStatement> statements,
      final Map<String, List<InsertRowStatement>> databaseInsertRowStatementMap) {
    for (final Map.Entry<String, List<InsertRowStatement>> insertRows :
        databaseInsertRowStatementMap.entrySet()) {
      final InsertRowsStatement statement = new InsertRowsStatement();
      statement.setInsertRowStatementList(insertRows.getValue());
      if (insertRows.getKey() != null) {
        statement.setDatabaseName(insertRows.getKey());
      }
      statements.add(statement);
    }
  }

  private void addTreeModelInsertTabletsStatements(
      final List<InsertBaseStatement> statements,
      final Map<String, List<InsertTabletStatement>> databaseInsertTabletStatementMap) {
    for (final Map.Entry<String, List<InsertTabletStatement>> insertTablets :
        databaseInsertTabletStatementMap.entrySet()) {
      final InsertMultiTabletsStatement statement = new InsertMultiTabletsStatement();
      statement.setInsertTabletStatementList(insertTablets.getValue());
      if (insertTablets.getKey() != null) {
        statement.setDatabaseName(insertTablets.getKey());
      }
      statements.add(statement);
    }
  }

  /////////////////////////////// Thrift ///////////////////////////////

  public static PipeTransferTabletBatchReqV2 toTPipeTransferReq(
      final List<ByteBuffer> insertNodeBuffers,
      final List<ByteBuffer> tabletBuffers,
      final List<String> insertNodeDataBases,
      final List<String> tabletDataBases)
      throws IOException {
    final PipeTransferTabletBatchReqV2 batchReq = new PipeTransferTabletBatchReqV2();

    batchReq.version = IoTDBSinkRequestVersion.VERSION_1.getVersion();
    batchReq.type = PipeRequestType.TRANSFER_TABLET_BATCH_V2.getType();
    try (final PublicBAOS byteArrayOutputStream =
            new PublicBAOS(
                calculateSerializedSize(
                    insertNodeBuffers, tabletBuffers, insertNodeDataBases, tabletDataBases));
        final DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream)) {
      // Binary buffer, for rolling upgrade
      ReadWriteIOUtils.write(0, outputStream);

      // Insert-node and raw-tablet serializations are self-delimiting, so their lengths are not
      // written separately.
      ReadWriteIOUtils.write(insertNodeBuffers.size(), outputStream);
      for (int i = 0; i < insertNodeBuffers.size(); i++) {
        final ByteBuffer insertNodeBuffer = insertNodeBuffers.get(i);
        outputStream.write(
            insertNodeBuffer.array(),
            insertNodeBuffer.arrayOffset() + insertNodeBuffer.position(),
            insertNodeBuffer.remaining());
        ReadWriteIOUtils.write(insertNodeDataBases.get(i), outputStream);
      }

      ReadWriteIOUtils.write(tabletBuffers.size(), outputStream);
      for (int i = 0; i < tabletBuffers.size(); i++) {
        final ByteBuffer tabletBuffer = tabletBuffers.get(i);
        outputStream.write(
            tabletBuffer.array(),
            tabletBuffer.arrayOffset() + tabletBuffer.position(),
            tabletBuffer.remaining());
        ReadWriteIOUtils.write(tabletDataBases.get(i), outputStream);
      }

      batchReq.body =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
      batchReq.bodyForEquality = batchReq.body.slice();
    }

    return batchReq;
  }

  static int calculateSerializedSize(
      final List<ByteBuffer> insertNodeBuffers,
      final List<ByteBuffer> tabletBuffers,
      final List<String> insertNodeDataBases,
      final List<String> tabletDataBases) {
    int size = BATCH_REQUEST_COUNT_SERIALIZED_SIZE;
    for (int i = 0; i < insertNodeBuffers.size(); i++) {
      size += insertNodeBuffers.get(i).remaining();
      size += ReadWriteIOUtils.sizeToWrite(insertNodeDataBases.get(i));
    }
    for (int i = 0; i < tabletBuffers.size(); i++) {
      size += tabletBuffers.get(i).remaining();
      size += ReadWriteIOUtils.sizeToWrite(tabletDataBases.get(i));
    }
    return size;
  }

  public static PipeTransferTabletBatchReqV2 fromTPipeTransferReq(
      final org.apache.iotdb.service.rpc.thrift.TPipeTransferReq transferReq) {
    final PipeTransferTabletBatchReqV2 batchReq = new PipeTransferTabletBatchReqV2();
    batchReq.bodyForEquality = transferReq.body.slice();

    // Binary req, for rolling upgrade
    ReadWriteIOUtils.readInt(transferReq.body);

    final int insertNodeCount = ReadWriteIOUtils.readInt(transferReq.body);
    for (int i = 0; i < insertNodeCount; ++i) {
      batchReq.insertNodeReqs.add(
          PipeTransferTabletInsertNodeReqV2.toTabletInsertNodeReq(
              (InsertNode) PlanFragment.deserializeHelper(transferReq.body, null),
              ReadWriteIOUtils.readString(transferReq.body)));
    }

    batchReq.rawTabletCount = ReadWriteIOUtils.readInt(transferReq.body);
    batchReq.rawTabletBuffer = transferReq.body.slice();
    batchReq.rawTabletStringInternPool =
        batchReq.rawTabletCount > 1 ? new TabletStringInternPool() : null;
    transferReq.body.position(transferReq.body.limit());

    batchReq.version = transferReq.version;
    batchReq.type = transferReq.type;
    batchReq.body = transferReq.body;

    return batchReq;
  }

  /////////////////////////////// TestOnly ///////////////////////////////

  @TestOnly
  public List<PipeTransferTabletInsertNodeReqV2> getInsertNodeReqs() {
    return insertNodeReqs;
  }

  @TestOnly
  public List<PipeTransferTabletRawReqV2> getTabletReqs() {
    materializeRawTabletReqs();
    return tabletReqs;
  }

  /////////////////////////////// Object ///////////////////////////////

  @Override
  public boolean equals(final Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null || getClass() != obj.getClass()) {
      return false;
    }
    final PipeTransferTabletBatchReqV2 that = (PipeTransferTabletBatchReqV2) obj;
    return Objects.equals(insertNodeReqs, that.insertNodeReqs)
        && version == that.version
        && type == that.type
        && areBuffersEqual(getBodyForEquality(), that.getBodyForEquality());
  }

  @Override
  public int hashCode() {
    return Objects.hash(insertNodeReqs, version, type, bufferHashCode(getBodyForEquality()));
  }

  private ByteBuffer getBodyForEquality() {
    return bodyForEquality == null ? body : bodyForEquality;
  }

  private static boolean areBuffersEqual(final ByteBuffer left, final ByteBuffer right) {
    if (left == right) {
      return true;
    }
    if (left == null || right == null) {
      return false;
    }

    final ByteBuffer leftDuplicate = left.duplicate();
    final ByteBuffer rightDuplicate = right.duplicate();
    leftDuplicate.position(0);
    rightDuplicate.position(0);
    return leftDuplicate.equals(rightDuplicate);
  }

  private static int bufferHashCode(final ByteBuffer buffer) {
    if (buffer == null) {
      return 0;
    }

    final ByteBuffer duplicate = buffer.duplicate();
    duplicate.position(0);
    return duplicate.hashCode();
  }
}
