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

package org.apache.iotdb.confignode.procedure.store;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.consensus.request.ConfigPhysicalPlan;
import org.apache.iotdb.confignode.consensus.request.write.procedure.DeleteProcedurePlan;
import org.apache.iotdb.confignode.consensus.request.write.procedure.UpdateProcedurePlan;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.impl.pipe.AbstractOperatePipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.schema.DeleteDatabaseProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.DeleteTimeSeriesProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.DropTableColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.DropViewColumnProcedure;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class ConfigProcedureStore implements IProcedureStore<ConfigNodeProcedureEnv> {

  private static final Logger LOG = LoggerFactory.getLogger(ConfigProcedureStore.class);

  private volatile boolean isRunning = false;
  private final ProcedureInfo procedureInfo;
  private final String procedureWalDir =
      CommonDescriptor.getInstance().getConfig().getProcedureWalFolder();
  private final ConfigManager configManager;

  public ConfigProcedureStore(ConfigManager configManager, ProcedureInfo procedureInfo) {
    this.configManager = configManager;
    this.procedureInfo = procedureInfo;
    try {
      checkProcWalDir(procedureWalDir);
    } catch (IOException e) {
      LOG.error(ConfigNodeMessages.CONFIGPROCEDURESTORE_START_FAILED, e);
    }
  }

  @Override
  public boolean isRunning() {
    return isRunning;
  }

  @Override
  public void setRunning(boolean running) {
    this.isRunning = running;
  }

  @Override
  public List<Procedure<ConfigNodeProcedureEnv>> load() {
    return copyDurableProcedures(procedureInfo.oldLoad());
  }

  @Override
  public List<Procedure<ConfigNodeProcedureEnv>> getProcedures() {
    return copyDurableProcedures(procedureInfo.getProcedures());
  }

  private List<Procedure<ConfigNodeProcedureEnv>> copyDurableProcedures(
      List<Procedure<ConfigNodeProcedureEnv>> procedures) {
    final List<Procedure<ConfigNodeProcedureEnv>> copies = new ArrayList<>(procedures.size());
    for (Procedure<ConfigNodeProcedureEnv> procedure : procedures) {
      try {
        copies.add(copyDurableProcedure(procedure));
      } catch (IOException e) {
        throw new IllegalStateException(ConfigNodeMessages.LOAD_PROCEDURE_WAL_FAILED, e);
      }
    }
    return copies;
  }

  private Procedure<ConfigNodeProcedureEnv> copyDurableProcedure(
      Procedure<ConfigNodeProcedureEnv> procedure) throws IOException {
    if (procedure instanceof DeleteTimeSeriesProcedure
        || procedure instanceof DeleteDatabaseProcedure
        || (procedure instanceof DropTableColumnProcedure
            && !(procedure instanceof DropViewColumnProcedure))
        || (procedure instanceof AbstractOperatePipeProcedureV2 pipeProcedure
            && pipeProcedure.isClientOperation())) {
      // ProcedureInfo retains the last consensus-applied instance while ProcedureExecutor mutates
      // its working procedure before persisting each transition. Sharing the instance would make
      // an uncommitted state appear durable when a consensus write fails, corrupting retries and
      // recovery. Round-trip through the update plan to isolate the stored and running copies.
      return ((UpdateProcedurePlan)
              ConfigPhysicalPlan.Factory.create(
                  new UpdateProcedurePlan(procedure).serializeToByteBuffer()))
          .getProcedure();
    }
    return procedure;
  }

  @Override
  public ProcedureInfo getProcedureInfo() {
    return procedureInfo;
  }

  @Override
  public long getNextProcId() {
    return procedureInfo.getNextProcId();
  }

  @Override
  public void update(Procedure<ConfigNodeProcedureEnv> procedure) throws Exception {
    Objects.requireNonNull(
        ProcedureFactory.getProcedureType(procedure),
        ConfigNodeMessages.EXCEPTION_PROCEDURE_TYPE_IS_NULL_93147BD3);
    final UpdateProcedurePlan updateProcedurePlan =
        new UpdateProcedurePlan(copyDurableProcedure(procedure));
    try {
      final TSStatus status = configManager.getConsensusManager().write(updateProcedurePlan);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new IoTDBException(status);
      }
    } catch (ConsensusException e) {
      LOG.warn(
          ConfigNodeMessages.LOG_PID_ARG_FAILED_WRITE_UPDATE_API_EXECUTING_CONSENSUS_LAYER_824FB30E,
          procedure.getProcId(),
          e);
      // In consensus layer API, do nothing but just throw an exception to let upper caller handle
      // it.
      throw e;
    }
  }

  @Override
  public void update(Procedure[] subprocs) throws Exception {
    for (Procedure subproc : subprocs) {
      update(subproc);
    }
  }

  @Override
  public void delete(long procId) throws Exception {
    DeleteProcedurePlan deleteProcedurePlan = new DeleteProcedurePlan();
    deleteProcedurePlan.setProcId(procId);
    try {
      configManager.getConsensusManager().write(deleteProcedurePlan);
    } catch (ConsensusException e) {
      LOG.warn(
          ConfigNodeMessages.LOG_PID_ARG_FAILED_WRITE_DELETE_API_EXECUTING_CONSENSUS_LAYER_0E758BF5,
          procId,
          e);
      // In consensus layer API, do nothing but just throw an exception to let upper caller handle
      // it.
      throw e;
    }
  }

  @Override
  public void delete(long[] childProcIds) throws Exception {
    for (long childProcId : childProcIds) {
      delete(childProcId);
    }
  }

  @Override
  public void delete(long[] batchIds, int startIndex, int batchCount) throws Exception {
    for (int i = startIndex; i < batchCount; i++) {
      delete(batchIds[i]);
    }
  }

  /** clean all the wal, used for unit test. */
  public void cleanup() {
    // no op
  }

  public void stop() {
    isRunning = false;
  }

  @Override
  public void start() {
    if (!isRunning) {
      isRunning = true;
    }
  }

  private void checkProcWalDir(String procedureWalDir) throws IOException {
    File dir = new File(procedureWalDir);
    checkOldProcWalDir(dir);
  }

  @TestOnly
  public static void createOldProcWalDir() throws IOException {
    File dir = new File(CommonDescriptor.getInstance().getConfig().getProcedureWalFolder());
    if (!dir.exists()) {
      if (dir.mkdirs()) {
        LOG.info(ConfigNodeMessages.MAKE_PROCEDURE_WAL_DIR, dir);
      } else {
        throw new IOException(
            String.format(
                ConfigNodeMessages.START_CONFIGNODE_FAILED_BECAUSE_COULDN_T_MAKE_SYSTEM_DIRS,
                dir.getAbsolutePath()));
      }
    }
  }

  private void checkOldProcWalDir(File newDir) {
    File oldDir = new File(CommonDescriptor.getInstance().getConfig().getOldProcedureWalFolder());
    if (oldDir.exists()) {
      FileUtils.moveFileSafe(oldDir, newDir);
    }
  }

  @Override
  public boolean isOldVersionProcedureStore() {
    return procedureInfo.isOldVersion();
  }
}
