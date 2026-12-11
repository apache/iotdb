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

package org.apache.iotdb.confignode.persistence.pipe;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.executable.ExecutableManager;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.ConfigNodePipePluginMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;
import org.apache.iotdb.commons.pipe.agent.plugin.service.PipePluginClassLoader;
import org.apache.iotdb.commons.pipe.agent.plugin.service.PipePluginClassLoaderManager;
import org.apache.iotdb.commons.pipe.agent.plugin.service.PipePluginExecutableManager;
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.datastructure.visibility.Visibility;
import org.apache.iotdb.commons.pipe.datastructure.visibility.VisibilityUtils;
import org.apache.iotdb.commons.snapshot.SnapshotProcessor;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.read.pipe.plugin.GetPipePluginJarPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.plugin.CreatePipePluginPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.plugin.DropPipePluginPlan;
import org.apache.iotdb.confignode.consensus.response.JarResp;
import org.apache.iotdb.confignode.consensus.response.pipe.plugin.PipePluginTableResp;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.consensus.common.DataSet;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin.DO_NOTHING_PROCESSOR;
import static org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin.IOTDB_EXTRACTOR;
import static org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin.IOTDB_THRIFT_CONNECTOR;

public class PipePluginInfo implements SnapshotProcessor {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipePluginInfo.class);
  private static final ConfigNodeConfig CONFIG_NODE_CONF =
      ConfigNodeDescriptor.getInstance().getConf();
  private static final String SNAPSHOT_FILE_NAME = "pipe_plugin_info.bin";

  private final ReentrantLock pipePluginInfoLock = new ReentrantLock();

  private final ConfigNodePipePluginMetaKeeper pipePluginMetaKeeper;
  private final PipePluginExecutableManager pipePluginExecutableManager;
  private final PipePluginClassLoaderManager classLoaderManager;

  public PipePluginInfo() throws IOException {
    this.pipePluginMetaKeeper = new ConfigNodePipePluginMetaKeeper();
    this.pipePluginExecutableManager =
        PipePluginExecutableManager.setupAndGetInstance(
            CONFIG_NODE_CONF.getPipeTemporaryLibDir(), CONFIG_NODE_CONF.getPipeDir());
    this.classLoaderManager =
        PipePluginClassLoaderManager.setupAndGetInstance(CONFIG_NODE_CONF.getPipeDir());
  }

  /////////////////////////////// Lock ///////////////////////////////

  public void acquirePipePluginInfoLock() {
    pipePluginInfoLock.lock();
  }

  public void releasePipePluginInfoLock() {
    pipePluginInfoLock.unlock();
  }

  /////////////////////////////// Validator ///////////////////////////////

  /**
   * @return true if the pipe plugin is already created and the isSetIfNotExistsCondition is true,
   *     false otherwise
   * @throws PipeException if the pipe plugin is already created and the isSetIfNotExistsCondition
   *     is false
   */
  public boolean validateBeforeCreatingPipePlugin(
      final String pluginName, final boolean isSetIfNotExistsCondition) {
    // both build-in and user defined pipe plugin should be unique
    if (pipePluginMetaKeeper.containsPipePlugin(pluginName)) {
      final PipePluginMeta existedPipePluginMeta =
          pipePluginMetaKeeper.getPipePluginMeta(pluginName);
      final String loadingFailureMessage = existedPipePluginMeta.getPluginLoadingExceptionMessage();
      if (loadingFailureMessage != null) {
        throw new PipeException(
            String.format(
                ConfigNodeMessages.FAILED_TO_CREATE_PIPEPLUGIN_THIS_PIPEPLUGIN_EXISTS_BUT_FAILED_TO,
                pluginName,
                loadingFailureMessage));
      }
      if (isSetIfNotExistsCondition) {
        return true;
      }
      throw new PipeException(
          String.format(
              ConfigNodeMessages.FAILED_TO_CREATE_PIPEPLUGIN_THE_SAME_NAME_PIPEPLUGIN_HAS_BEEN,
              pluginName));
    }
    return false;
  }

  /**
   * @return true if the pipe plugin is not created and the isSetIfExistsCondition is true, false
   *     otherwise
   * @throws PipeException if the pipe plugin is not created and the isSetIfExistsCondition is false
   */
  public boolean validateBeforeDroppingPipePlugin(
      final String pluginName, final boolean isSetIfExistsCondition) {
    if (!pipePluginMetaKeeper.containsPipePlugin(pluginName)) {
      if (isSetIfExistsCondition) {
        return true;
      }
      throw new PipeException(
          String.format(
              ConfigNodeMessages.FAILED_TO_DROP_PIPEPLUGIN_THIS_PIPEPLUGIN_HAS_NOT_BEEN_CREATED,
              pluginName));
    }
    if (pipePluginMetaKeeper.getPipePluginMeta(pluginName).isBuiltin()) {
      throw new PipeException(
          String.format(
              ConfigNodeMessages.FAILED_TO_DROP_PIPEPLUGIN_THE_PIPEPLUGIN_IS_A_BUILT_IN,
              pluginName));
    }
    return false;
  }

  public boolean isPipePluginExisted(final String pipePluginName, final boolean isTableModel) {
    acquirePipePluginInfoLock();
    try {
      return pipePluginMetaKeeper.containsPipePlugin(pipePluginName)
          && pipePluginMetaKeeper.visibleUnder(pipePluginName, isTableModel);
    } finally {
      releasePipePluginInfoLock();
    }
  }

  public boolean isJarNeededToBeSavedWhenCreatingPipePlugin(final String jarName) {
    return !pipePluginMetaKeeper.containsJar(jarName);
  }

  public void checkPipePluginExistence(
      final Map<String, String> sourceAttributes,
      final Map<String, String> processorAttributes,
      final Map<String, String> sinkAttributes) {
    final PipeParameters sourceParameters = new PipeParameters(sourceAttributes);
    final String sourcePluginName =
        sourceParameters.getStringOrDefault(
            Arrays.asList(PipeSourceConstant.EXTRACTOR_KEY, PipeSourceConstant.SOURCE_KEY),
            IOTDB_EXTRACTOR.getPipePluginName());
    if (!pipePluginMetaKeeper.containsPipePlugin(sourcePluginName)) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_PIPE_THE_PIPE_EXTRACTOR_PLUGIN_ARG_DOES_NOT_EXIST_70C3F187,
              sourcePluginName);
      LOGGER.info(exceptionMessage);
      throw new PipeException(exceptionMessage);
    }
    checkPipePluginAvailabilityForPipeCreation(sourcePluginName, "source");

    final PipeParameters processorParameters = new PipeParameters(processorAttributes);
    final String processorPluginName =
        processorParameters.getStringOrDefault(
            PipeProcessorConstant.PROCESSOR_KEY, DO_NOTHING_PROCESSOR.getPipePluginName());
    if (!pipePluginMetaKeeper.containsPipePlugin(processorPluginName)) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_PIPE_THE_PIPE_PROCESSOR_PLUGIN_ARG_DOES_NOT_EXIST_6C22D67D,
              processorPluginName);
      LOGGER.warn(exceptionMessage);
      throw new PipeException(exceptionMessage);
    }
    checkPipePluginAvailabilityForPipeCreation(processorPluginName, "processor");

    final PipeParameters sinkParameters = new PipeParameters(sinkAttributes);
    final String sinkPluginName =
        sinkParameters.getStringOrDefault(
            Arrays.asList(PipeSinkConstant.CONNECTOR_KEY, PipeSinkConstant.SINK_KEY),
            IOTDB_THRIFT_CONNECTOR.getPipePluginName());
    if (!pipePluginMetaKeeper.containsPipePlugin(sinkPluginName)) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_PIPE_THE_PIPE_CONNECTOR_PLUGIN_ARG_DOES_NOT_EXIST_4FC620C9,
              sinkPluginName);
      LOGGER.warn(exceptionMessage);
      throw new PipeException(exceptionMessage);
    }
    checkPipePluginAvailabilityForPipeCreation(sinkPluginName, "sink");
  }

  /////////////////////////////// Pipe Plugin Management ///////////////////////////////

  public TSStatus createPipePlugin(final CreatePipePluginPlan createPipePluginPlan) {
    final PipePluginMeta pipePluginMeta = createPipePluginPlan.getPipePluginMeta();
    try {
      final String pluginName = pipePluginMeta.getPluginName();
      final String className = pipePluginMeta.getClassName();
      final String jarName = pipePluginMeta.getJarName();

      if (createPipePluginPlan.getJarFile() != null) {
        savePipePluginWithRollback(createPipePluginPlan);
      } else {
        final String existed = pipePluginMetaKeeper.getPluginNameByJarName(jarName);
        if (Objects.nonNull(existed)) {
          final PipePluginMeta existedPipePluginMeta =
              pipePluginMetaKeeper.getPipePluginMeta(existed);
          final String existedLoadingFailureMessage =
              existedPipePluginMeta.getPluginLoadingExceptionMessage();
          if (existedLoadingFailureMessage != null) {
            throw new PipeException(
                String.format(
                    ConfigNodeMessages.FAILED_TO_CREATE_PIPEPLUGIN_SOURCE_PIPEPLUGIN_FAILED_TO_LOAD,
                    pluginName,
                    existed,
                    existedLoadingFailureMessage));
          }
          if (!pipePluginExecutableManager.hasPluginFileUnderInstallDir(existed, jarName)) {
            throw new PipeException(
                String.format(
                    ConfigNodeMessages
                        .FAILED_TO_CREATE_PIPEPLUGIN_SOURCE_PIPEPLUGIN_JAR_DOES_NOT_EXIST,
                    pluginName,
                    existed,
                    jarName));
          }
          pipePluginExecutableManager.linkExistedPlugin(existed, pluginName, jarName);
          computeFromPluginClass(pluginName, className);
        } else {
          throw new PipeException(
              String.format(
                  ConfigNodeMessages.THE_S_CREATION_HAS_NOT_PASSED_IN_JARNAME_WHICH_DOES,
                  pluginName));
        }
      }

      // try to drop the old pipe plugin if exists to reduce the effect of the inconsistency
      dropPipePlugin(new DropPipePluginPlan(pluginName));

      pipePluginMetaKeeper.addPipePluginMeta(pluginName, pipePluginMeta);
      pipePluginMetaKeeper.addJarNameAndMd5(jarName, pipePluginMeta.getJarMD5());

      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (final Throwable e) {
      final String errorMessage =
          String.format(
              ManagerMessages
                  .MESSAGE_FAILED_TO_EXECUTE_CREATEPIPEPLUGIN_ARG_ON_CONFIG_NODES_BECAUSE_OF_ARG_BD0C8727,
              createPipePluginPlan.getPipePluginMeta().getPluginName(),
              e);
      LOGGER.warn(errorMessage, e);
      return new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
          .setMessage(errorMessage);
    }
  }

  private void savePipePluginWithRollback(final CreatePipePluginPlan createPipePluginPlan)
      throws Throwable {
    final PipePluginMeta pipePluginMeta = createPipePluginPlan.getPipePluginMeta();
    final String pluginName = pipePluginMeta.getPluginName();
    final String className = pipePluginMeta.getClassName();
    final String jarName = pipePluginMeta.getJarName();
    try {
      pipePluginExecutableManager.savePluginToInstallDir(
          ByteBuffer.wrap(createPipePluginPlan.getJarFile().getValues()), pluginName, jarName);
      computeFromPluginClass(pluginName, className);
    } catch (final Throwable e) {
      // We need to rollback if the creation has failed
      pipePluginExecutableManager.removePluginFileUnderLibRoot(pluginName, jarName);
      throw e;
    }
  }

  private void computeFromPluginClass(final String pluginName, final String className)
      throws Throwable {
    final String pluginDirPath = pipePluginExecutableManager.getPluginsDirPath(pluginName);
    final PipePluginClassLoader pipePluginClassLoader =
        classLoaderManager.createPipePluginClassLoader(pluginDirPath);
    try {
      final Class<?> pluginClass = Class.forName(className, true, pipePluginClassLoader);
      pipePluginMetaKeeper.addPipePluginVisibility(
          pluginName, VisibilityUtils.calculateFromPluginClass(pluginClass));
      classLoaderManager.addPluginAndClassLoader(pluginName, pipePluginClassLoader);
    } catch (final Throwable e) {
      try {
        pipePluginClassLoader.close();
      } catch (final Exception ignored) {
      }
      throw e;
    }
  }

  public TSStatus dropPipePlugin(final DropPipePluginPlan dropPipePluginPlan) {
    final String pluginName = dropPipePluginPlan.getPluginName();

    if (pipePluginMetaKeeper.containsPipePlugin(pluginName)) {
      String jarName = pipePluginMetaKeeper.getPipePluginMeta(pluginName).getJarName();
      pipePluginMetaKeeper.removeJarNameAndMd5IfPossible(jarName);
      pipePluginMetaKeeper.removePipePluginMeta(pluginName);
      pipePluginMetaKeeper.removePipePluginVisibility(pluginName);

      try {
        pipePluginExecutableManager.removePluginFileUnderLibRoot(pluginName, jarName);
        classLoaderManager.removePluginClassLoader(pluginName);
      } catch (IOException e) {
        final String errorMessage =
            String.format(
                ManagerMessages
                    .MESSAGE_FAILED_TO_EXECUTE_DROPPIPEPLUGIN_ARG_ON_CONFIG_NODES_BECAUSE_OF_ARG_21A255A2,
                pluginName,
                e);
        LOGGER.warn(errorMessage, e);
        return new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
            .setMessage(errorMessage);
      }
    }

    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  public DataSet showPipePlugins() {
    return new PipePluginTableResp(
        new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
        StreamSupport.stream(pipePluginMetaKeeper.getAllPipePluginMeta().spliterator(), false)
            .collect(Collectors.toList()),
        pipePluginMetaKeeper.getPipePluginNameToVisibilityMap());
  }

  public JarResp getPipePluginJar(final GetPipePluginJarPlan getPipePluginJarPlan) {
    try {
      final List<ByteBuffer> jarList = new ArrayList<>();
      final PipePluginExecutableManager manager = PipePluginExecutableManager.getInstance();

      for (final String jarName : getPipePluginJarPlan.getJarNames()) {
        String pluginName = pipePluginMetaKeeper.getPluginNameByJarName(jarName);
        if (pluginName == null) {
          throw new PipeException(String.format(ConfigNodeMessages.DOES_NOT_EXIST, jarName));
        }

        String jarPath = manager.getPluginInstallPathV2(pluginName, jarName);

        boolean isJarExistedInV2Dir = Files.exists(Paths.get(jarPath));
        if (!isJarExistedInV2Dir) {
          jarPath = manager.getPluginInstallPathV1(jarName);
        }

        if (!Files.exists(Paths.get(jarPath))) {
          throw new PipeException(String.format(ConfigNodeMessages.DOES_NOT_EXIST, jarName));
        }

        ByteBuffer byteBuffer = ExecutableManager.transferToBytebuffer(jarPath);
        if (!isJarExistedInV2Dir) {
          pipePluginExecutableManager.savePluginToInstallDir(
              byteBuffer.duplicate(), pluginName, jarName);
        }

        jarList.add(byteBuffer);
      }
      return new JarResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()), jarList);
    } catch (final Exception e) {
      LOGGER.error(ConfigNodeMessages.GET_PIPEPLUGIN_JAR_FAILED, e);
      return new JarResp(
          new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
              .setMessage(ConfigNodeMessages.GET_PIPEPLUGIN_JAR_FAILED_BECAUSE + e.getMessage()),
          Collections.emptyList());
    }
  }

  /////////////////////////////// Snapshot Processor ///////////////////////////////

  @Override
  public boolean processTakeSnapshot(final File snapshotDir) throws IOException {
    acquirePipePluginInfoLock();
    try {
      final File snapshotFile = new File(snapshotDir, SNAPSHOT_FILE_NAME);
      if (snapshotFile.exists() && snapshotFile.isFile()) {
        LOGGER.error(
            ConfigNodeMessages.FAILED_TO_TAKE_SNAPSHOT_BECAUSE_SNAPSHOT_FILE_IS_ALREADY_EXIST,
            snapshotFile.getAbsolutePath());
        return false;
      }

      try (final FileOutputStream fileOutputStream = new FileOutputStream(snapshotFile)) {
        pipePluginMetaKeeper.processTakeSnapshot(fileOutputStream);
        fileOutputStream.getFD().sync();
      }
      return true;
    } finally {
      releasePipePluginInfoLock();
    }
  }

  @Override
  public void processLoadSnapshot(final File snapshotDir) throws IOException {
    acquirePipePluginInfoLock();
    try {
      final File snapshotFile = new File(snapshotDir, SNAPSHOT_FILE_NAME);
      if (!snapshotFile.exists() || !snapshotFile.isFile()) {
        LOGGER.error(
            ConfigNodeMessages.FAILED_TO_LOAD_SNAPSHOT_SNAPSHOT_FILE_IS_NOT_EXIST,
            snapshotFile.getAbsolutePath());
        return;
      }

      try (final FileInputStream fileInputStream = new FileInputStream(snapshotFile)) {
        pipePluginMetaKeeper.processLoadSnapshot(fileInputStream);
      }

      for (final PipePluginMeta pipePluginMeta : pipePluginMetaKeeper.getAllPipePluginMeta()) {
        if (pipePluginMeta.isBuiltin()) {
          continue;
        }
        createPipePluginOnStartup(pipePluginMeta, snapshotFile);
      }
    } finally {
      releasePipePluginInfoLock();
    }
  }

  private String getRootCauseMessage(final Throwable throwable) {
    Throwable current = throwable;
    while (current.getCause() != null && current.getCause() != current) {
      current = current.getCause();
    }
    final String message = current.getMessage();
    return current.getClass().getSimpleName() + (message == null ? "" : (": " + message));
  }

  private void checkPipePluginAvailabilityForPipeCreation(
      final String pluginName, final String pluginType) {
    final PipePluginMeta pipePluginMeta = pipePluginMetaKeeper.getPipePluginMeta(pluginName);
    final String loadingFailureMessage = pipePluginMeta.getPluginLoadingExceptionMessage();
    if (loadingFailureMessage != null) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_PIPE_THE_PIPE_ARG_PLUGIN_ARG_FAILED_TO_LOAD_ARG_EBEB74CC,
              pluginType,
              pluginName,
              loadingFailureMessage);
      LOGGER.warn(exceptionMessage);
      throw new PipeException(exceptionMessage);
    }
  }

  private void createPipePluginOnStartup(
      final PipePluginMeta pipePluginMeta, final File snapshotFile) {
    final String pluginName = pipePluginMeta.getPluginName();
    try {
      final String pluginDirPath = pipePluginExecutableManager.getPluginsDirPath(pluginName);
      final PipePluginClassLoader pipePluginClassLoader =
          classLoaderManager.createPipePluginClassLoader(pluginDirPath);
      try {
        final Class<?> pluginClass =
            Class.forName(pipePluginMeta.getClassName(), true, pipePluginClassLoader);
        pipePluginMetaKeeper.addPipePluginVisibility(
            pluginName, VisibilityUtils.calculateFromPluginClass(pluginClass));
        pipePluginMetaKeeper.addPipePluginMeta(
            pluginName,
            new PipePluginMeta(
                pipePluginMeta.getPluginName(),
                pipePluginMeta.getClassName(),
                pipePluginMeta.isBuiltin(),
                pipePluginMeta.getJarName(),
                pipePluginMeta.getJarMD5(),
                null,
                pipePluginMeta.getUriString()));
        classLoaderManager.addPluginAndClassLoader(pluginName, pipePluginClassLoader);
      } catch (final Throwable e) {
        try {
          pipePluginClassLoader.close();
        } catch (final Exception ignored) {
        }
        throw e;
      }
    } catch (final Throwable e) {
      pipePluginMetaKeeper.addPipePluginMeta(
          pluginName,
          new PipePluginMeta(
              pipePluginMeta.getPluginName(),
              pipePluginMeta.getClassName(),
              pipePluginMeta.isBuiltin(),
              pipePluginMeta.getJarName(),
              pipePluginMeta.getJarMD5(),
              getRootCauseMessage(e),
              pipePluginMeta.getUriString()));
      pipePluginMetaKeeper.addPipePluginVisibility(pluginName, Visibility.BOTH);
      LOGGER.warn(
          ConfigNodeMessages.FAILED_TO_LOAD_PLUGIN_CLASS_FOR_PLUGIN_WHEN_LOADING_SNAPSHOT,
          pluginName,
          snapshotFile.getAbsolutePath(),
          e);
    }
  }

  /////////////////////////////// hashCode & equals ///////////////////////////////

  @Override
  public int hashCode() {
    return Objects.hash(pipePluginMetaKeeper, pipePluginExecutableManager);
  }

  @Override
  public boolean equals(final Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null) {
      return false;
    }
    if (getClass() != obj.getClass()) {
      return false;
    }
    final PipePluginInfo other = (PipePluginInfo) obj;
    return Objects.equals(pipePluginExecutableManager, other.pipePluginExecutableManager)
        && Objects.equals(pipePluginMetaKeeper, other.pipePluginMetaKeeper);
  }

  @Override
  public String toString() {
    return "PipePluginInfo [pipePluginMetaKeeper="
        + pipePluginMetaKeeper
        + ", pipePluginExecutableManager="
        + pipePluginExecutableManager
        + "]";
  }
}
