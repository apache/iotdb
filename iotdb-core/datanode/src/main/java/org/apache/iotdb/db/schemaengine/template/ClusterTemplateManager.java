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

package org.apache.iotdb.db.schemaengine.template;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.runtime.SchemaExecutionException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.path.PathPatternUtil;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.rpc.thrift.TCreateSchemaTemplateReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetPathsSetTemplatesReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetPathsSetTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetTemplateResp;
import org.apache.iotdb.confignode.rpc.thrift.TSetSchemaTemplateReq;
import org.apache.iotdb.db.i18n.DataNodeSchemaMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.CreateSchemaTemplateStatement;
import org.apache.iotdb.db.utils.SchemaUtils;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.apache.iotdb.commons.conf.IoTDBConstant.MULTI_LEVEL_PATH_WILDCARD;
import static org.apache.iotdb.commons.conf.IoTDBConstant.ONE_LEVEL_PATH_WILDCARD;

public class ClusterTemplateManager implements ITemplateManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(ClusterTemplateManager.class);

  // A full device path has at least 3 nodes: root.<database>.<device>
  private static final int DEVICE_PATH_MIN_LENGTH = 3;

  // <TemplateId, Template>
  private final Map<Integer, Template> templateIdMap = new ConcurrentHashMap<>();
  // <TemplateName, TemplateId>
  private final Map<String, Integer> templateNameMap = new ConcurrentHashMap<>();

  // <FullPath, TemplateId>
  private final Map<PartialPath, Integer> pathSetTemplateMap = new ConcurrentHashMap<>();
  // <TemplateId, List<FullPath>>
  private final Map<Integer, List<PartialPath>> templateSetOnPathsMap = new ConcurrentHashMap<>();
  // The largest node length of the paths ever put into pathSetTemplateMap. It is only ever
  // increased, so it may over-estimate the current maximum (which only makes
  // checkAllRelatedTemplate fall back to the full scan) but never under-estimate it.
  private volatile int maxMountDepth = 0;

  // <FullPath, TemplateId>
  private final Map<PartialPath, Integer> pathPreSetTemplateMap = new ConcurrentHashMap<>();
  // <TemplateId, List<FullPath>>
  private final Map<Integer, Set<PartialPath>> templatePreSetOnPathsMap = new ConcurrentHashMap<>();

  private final ReentrantReadWriteLock readWriteLock = new ReentrantReadWriteLock();

  private static final class ClusterTemplateManagerHolder {
    private static final ClusterTemplateManager INSTANCE = new ClusterTemplateManager();

    private ClusterTemplateManagerHolder() {}
  }

  public static ClusterTemplateManager getInstance() {
    return ClusterTemplateManager.ClusterTemplateManagerHolder.INSTANCE;
  }

  private static final IClientManager<ConfigRegionId, ConfigNodeClient> CONFIG_NODE_CLIENT_MANAGER =
      ConfigNodeClientManager.getInstance();

  @Override
  public TSStatus createSchemaTemplate(CreateSchemaTemplateStatement statement) {
    TCreateSchemaTemplateReq req = constructTCreateSchemaTemplateReq(statement);
    try (ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      // Guardian statements for validity of datatype and encoding
      List<TSDataType> dataTypes = statement.getDataTypes();
      List<TSEncoding> encodings = statement.getEncodings();
      for (int i = 0; i < dataTypes.size(); i++) {
        SchemaUtils.checkDataTypeWithEncoding(dataTypes.get(i), encodings.get(i));
      }

      // Send request to some API server
      TSStatus tsStatus = configNodeClient.createSchemaTemplate(req);
      // Get response or throw exception
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != tsStatus.getCode()) {
        LOGGER.error(
            DataNodeSchemaMessages.FAILED_TO_CREATE_TEMPLATE, statement.getName(), tsStatus);
      }
      return tsStatus;
    } catch (MetadataException e) {
      throw new RuntimeException(
          new IoTDBException(
              DataNodeSchemaMessages.CREATE_TEMPLATE_ERROR_PREFIX + e.getMessage(),
              e,
              TSStatusCode.CREATE_TEMPLATE_ERROR.getStatusCode()));
    } catch (ClientManagerException | TException e) {
      throw wrapTemplateRpcException(
          String.format(
              DataNodeSchemaMessages.CREATE_TEMPLATE_ERROR, statement.getName(), e.getMessage()),
          e,
          TSStatusCode.CREATE_TEMPLATE_ERROR);
    }
  }

  private TCreateSchemaTemplateReq constructTCreateSchemaTemplateReq(
      CreateSchemaTemplateStatement statement) {
    TCreateSchemaTemplateReq req = new TCreateSchemaTemplateReq();
    try {
      Template template =
          new Template(
              statement.getName(),
              statement.getMeasurements(),
              statement.getDataTypes(),
              statement.getEncodings(),
              statement.getCompressors(),
              statement.isAligned());
      req.setName(template.getName());
      req.setSerializedTemplate(template.serialize());
    } catch (IllegalPathException e) {
      throw new SchemaExecutionException(e);
    }
    return req;
  }

  @Override
  public List<Template> getAllTemplates() {
    List<Template> templatesList = new ArrayList<>();
    try (ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      TGetAllTemplatesResp resp = configNodeClient.getAllTemplates();
      // Get response or throw exception
      if (resp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        List<ByteBuffer> list = resp.getTemplateList();
        list.forEach(
            templateData -> {
              Template template = new Template();
              template.deserialize(templateData);
              templatesList.add(template);
            });
      } else {
        throw new IoTDBRuntimeException(resp.getStatus());
      }
    } catch (ClientManagerException | TException e) {
      throw wrapTemplateRpcException(
          String.format(DataNodeSchemaMessages.GET_ALL_TEMPLATE_ERROR, e.getMessage()),
          e,
          TSStatusCode.UNDEFINED_TEMPLATE);
    }
    return templatesList;
  }

  @Override
  public Template getTemplate(String name) throws IoTDBException {
    try (ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      TGetTemplateResp resp = configNodeClient.getTemplate(name);
      if (resp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        byte[] templateBytes = resp.getTemplate();
        Template template = new Template();
        template.deserialize(ByteBuffer.wrap(templateBytes));
        return template;
      } else {
        throw new IoTDBException(resp.status);
      }
    } catch (ClientManagerException | TException e) {
      throw wrapTemplateRpcException(
          String.format(DataNodeSchemaMessages.GET_TEMPLATE_INFO_ERROR, name, e.getMessage()),
          e,
          TSStatusCode.UNDEFINED_TEMPLATE);
    }
  }

  private static RuntimeException wrapTemplateRpcException(
      String message, Exception cause, TSStatusCode statusCode) {
    IoTDBException exception = new IoTDBException(message, statusCode.getStatusCode());
    // Query error handling uses the deepest cause to determine the status and message.
    exception.addSuppressed(cause);
    return new RuntimeException(exception);
  }

  @Override
  public void setSchemaTemplate(String queryId, String name, PartialPath path) {
    try (ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      TSetSchemaTemplateReq req = new TSetSchemaTemplateReq();
      req.setQueryId(queryId);
      req.setName(name);
      req.setPath(path.getFullPath());

      TSStatus tsStatus;
      do {
        try {
          tsStatus = configNodeClient.setSchemaTemplate(req);
        } catch (TTransportException e) {
          if (e.getType() == TTransportException.TIMED_OUT
              || e.getCause() instanceof SocketTimeoutException) {
            // Time out mainly caused by slow execution, just wait
            tsStatus = RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
          } else {
            throw e;
          }
        }
        // Keep waiting until task ends
      } while (TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode() == tsStatus.getCode());

      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != tsStatus.getCode()) {
        LOGGER.warn(DataNodeSchemaMessages.FAILED_TO_SET_TEMPLATE, name, path, tsStatus);
        throw new IoTDBException(tsStatus);
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public List<PartialPath> getPathsSetTemplate(String name, PathPatternTree scope) {
    List<PartialPath> listPath = new ArrayList<>();
    try (ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      TGetPathsSetTemplatesResp resp =
          configNodeClient.getPathsSetTemplate(
              new TGetPathsSetTemplatesReq(name, scope.serialize()));
      if (resp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        if (resp.getPathList() != null) {
          resp.getPathList()
              .forEach(
                  item -> {
                    try {
                      listPath.add(new PartialPath(item));
                    } catch (IllegalPathException e) {
                      LOGGER.error(DataNodeSchemaMessages.ILLEGAL_PATH_LOG, item, e);
                    }
                  });
        }
      } else {
        throw new IoTDBException(resp.status);
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    return listPath;
  }

  @Override
  public Template getTemplate(int id) {
    readWriteLock.readLock().lock();
    try {
      return templateIdMap.get(id);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  @Override
  public Pair<Template, PartialPath> checkTemplateSetInfo(PartialPath devicePath) {
    readWriteLock.readLock().lock();
    try {
      if (pathSetTemplateMap.isEmpty()) {
        return null;
      }
      final String[] nodes = devicePath.getNodes();
      // A template can only be mounted on a database, on a device, or on an ancestor of a
      // device, so a mount path is never deeper than a full device path (>= 3 nodes). For
      // such inputs we look the path and its ancestors up directly, which turns the former
      // O(number of mount points) scan into O(path depth).
      // Shorter inputs (e.g. a database level pattern) keep the original scan so that the
      // returned result stays identical in every case.
      if (nodes.length >= DEVICE_PATH_MIN_LENGTH) {
        Integer templateId = pathSetTemplateMap.get(devicePath);
        if (templateId != null) {
          return new Pair<>(templateIdMap.get(templateId), devicePath);
        }
        for (int len = nodes.length - 1; len > 0; len--) {
          final PartialPath ancestor = new PartialPath(Arrays.copyOf(nodes, len));
          templateId = pathSetTemplateMap.get(ancestor);
          if (templateId != null) {
            return new Pair<>(templateIdMap.get(templateId), ancestor);
          }
        }
        return null;
      }
      for (PartialPath templateSetPath : pathSetTemplateMap.keySet()) {
        if (devicePath.startsWithOrEqual(templateSetPath.getNodes())) {
          return new Pair<>(
              templateIdMap.get(pathSetTemplateMap.get(templateSetPath)), templateSetPath);
        }
      }
      return null;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  @Override
  public Pair<Template, PartialPath> checkTemplateSetAndPreSetInfo(
      PartialPath timeSeriesPath, String alias) {
    readWriteLock.readLock().lock();
    try {
      for (PartialPath templateSetPath : pathSetTemplateMap.keySet()) {
        if (timeSeriesPath.startsWithOrPrefixOf(templateSetPath.getNodes())) {
          return new Pair<>(
              templateIdMap.get(pathSetTemplateMap.get(templateSetPath)), templateSetPath);
        }
        if (alias != null) {
          if (timeSeriesPath
              .getDevicePath()
              .concatNode(alias)
              .startsWithOrPrefixOf(templateSetPath.getNodes())) {
            return new Pair<>(
                templateIdMap.get(pathSetTemplateMap.get(templateSetPath)), templateSetPath);
          }
        }
      }
      for (PartialPath templatePreSetPath : pathPreSetTemplateMap.keySet()) {
        if (timeSeriesPath.startsWithOrPrefixOf(templatePreSetPath.getNodes())
            || timeSeriesPath.startsWithOrPrefixOf(
                timeSeriesPath.getDevicePath().concatNode(alias).getNodes())) {
          return new Pair<>(
              templateIdMap.get(pathPreSetTemplateMap.get(templatePreSetPath)), templatePreSetPath);
        }
        if (alias != null) {
          if (timeSeriesPath
              .getDevicePath()
              .concatNode(alias)
              .startsWithOrPrefixOf(templatePreSetPath.getNodes())) {
            return new Pair<>(
                templateIdMap.get(pathPreSetTemplateMap.get(templatePreSetPath)),
                templatePreSetPath);
          }
        }
      }
      return null;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  @Override
  public Pair<Template, List<PartialPath>> getAllPathsSetTemplate(String templateName) {
    readWriteLock.readLock().lock();
    try {
      if (!templateNameMap.containsKey(templateName)) {
        return null;
      }
      Template template = templateIdMap.get(templateNameMap.get(templateName));
      return new Pair<>(template, templateSetOnPathsMap.get(template.getId()));
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  @Override
  public Map<Integer, Template> checkAllRelatedTemplate(PartialPath pathPattern) {
    readWriteLock.readLock().lock();
    try {
      if (pathSetTemplateMap.isEmpty()) {
        return new HashMap<>();
      }
      // A mount point on P can only produce the timeseries P.<measurement>. A pattern that is
      // concrete up to a single trailing '*' (e.g. root.db.dev.*) therefore relates only to mount
      // points that are an ancestor-or-self of root.db.dev, plus mount points below it. The latter
      // set is empty as soon as the concrete prefix is at least as deep as the deepest mount point
      // ever seen (maxMountDepth), which is the common case. In that case the few candidates can be
      // looked up directly, turning the O(number of mount points) scan into O(path depth). Every
      // other pattern keeps the original scan so that the result stays identical.
      final String[] nodes = pathPattern.getNodes();
      int concretePrefixLength = nodes.length;
      final boolean singleLevelWildcardTail =
          concretePrefixLength >= 3
              && ONE_LEVEL_PATH_WILDCARD.equals(nodes[concretePrefixLength - 1]);
      if (singleLevelWildcardTail) {
        // e.g. root.db.dev.* : the trailing '*' consumes the measurement itself
        concretePrefixLength--;
      }
      boolean isConcretePrefix = true;
      for (int i = 0; i < concretePrefixLength; i++) {
        if (PathPatternUtil.hasWildcard(nodes[i])) {
          isConcretePrefix = false;
          break;
        }
      }
      if (isConcretePrefix
          && concretePrefixLength >= 1
          && (!singleLevelWildcardTail || concretePrefixLength >= maxMountDepth)) {
        final Map<Integer, Template> result = new HashMap<>(2);
        // up to and including the 1-node prefix "root", which is a legal mount point
        for (int len = concretePrefixLength; len >= 1; len--) {
          final PartialPath candidate =
              len == nodes.length ? pathPattern : new PartialPath(Arrays.copyOf(nodes, len));
          final Integer templateId = pathSetTemplateMap.get(candidate);
          if (templateId == null) {
            continue;
          }
          final Template template = templateIdMap.get(templateId);
          // a null template can never be "related"; keep it out instead of failing the request
          if (template != null && checkIsRelated(pathPattern, candidate, template)) {
            result.put(templateId, template);
          }
        }
        return result;
      }
      Map<Integer, Template> result = new HashMap<>();
      int templateId;
      Template template;
      for (Map.Entry<PartialPath, Integer> entry : pathSetTemplateMap.entrySet()) {
        templateId = entry.getValue();
        template = templateIdMap.get(templateId);
        if (checkIsRelated(pathPattern, entry.getKey(), template)) {
          result.put(templateId, template);
        }
      }
      return result;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  @Override
  public List<Template> getAllRelatedTemplates(PathPatternTree scope) {
    readWriteLock.readLock().lock();
    try {
      List<Template> result = new ArrayList<>();
      for (Map.Entry<Integer, List<PartialPath>> entry : templateSetOnPathsMap.entrySet()) {
        int templateId = entry.getKey();
        for (PartialPath path : entry.getValue()) {
          if (!scope
              .getOverlappedPathPatterns(path.concatNode(MULTI_LEVEL_PATH_WILDCARD))
              .isEmpty()) {
            result.add(templateIdMap.get(templateId));
            break;
          }
        }
      }
      return result;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  private boolean checkIsRelated(
      PartialPath pathPattern, PartialPath pathSetTemplate, Template template) {
    // e.g. given template t1(s1 int32) set on root.sg, the possible timeseries are matched by
    // root.sg.s1 or root.sg.**.s1
    // thus we check pathPattern.overlapWith(root.sg.s1) || pathPattern.overlapWith(root.sg.**.s1)
    // and the following logic is equivalent with the above expression

    String measurement = pathPattern.getTailNode();
    if (PathPatternUtil.hasWildcard(measurement)) {
      // if measurement is wildcard, e.g. root.sg.d1.**, root.sg.d1.*, root.sg.d1.s*
      return pathPattern.overlapWithFullPathPrefix(pathSetTemplate);
    }

    if (template.hasSchema(measurement)) {
      return pathPattern.overlapWith(
              pathSetTemplate.concatNode(MULTI_LEVEL_PATH_WILDCARD).concatNode(measurement))
          || pathPattern.overlapWith(pathSetTemplate.concatNode(measurement));
    }

    return false;
  }

  // This is used for template info sync when activating DataNode and registering into cluster. All
  // set and pre-set info will be updated.
  public void updateTemplateSetInfo(byte[] templateSetInfo) {
    if (templateSetInfo == null || templateSetInfo.length == 0) {
      return;
    }
    readWriteLock.writeLock().lock();
    try {
      ByteBuffer buffer = ByteBuffer.wrap(templateSetInfo);

      Map<Template, List<Pair<String, Boolean>>> parsedTemplateSetInfo =
          TemplateInternalRPCUtil.parseAddAllTemplateSetInfoBytes(buffer);
      for (Map.Entry<Template, List<Pair<String, Boolean>>> entry :
          parsedTemplateSetInfo.entrySet()) {

        Template template = entry.getKey();
        templateIdMap.put(template.getId(), template);
        templateNameMap.put(template.getName(), template.getId());

        for (Pair<String, Boolean> pathSetTemplate : entry.getValue()) {
          try {
            PartialPath path = new PartialPath(pathSetTemplate.left);
            if (pathSetTemplate.right) {
              // pre set
              pathPreSetTemplateMap.put(path, template.getId());
              Set<PartialPath> paths =
                  templatePreSetOnPathsMap.computeIfAbsent(
                      template.getId(), integer -> new HashSet<>());
              paths.add(path);
            } else {
              // commit set
              pathSetTemplateMap.put(path, template.getId());
              maxMountDepth = Math.max(maxMountDepth, path.getNodes().length);
              List<PartialPath> pathList =
                  templateSetOnPathsMap.computeIfAbsent(
                      template.getId(), integer -> new ArrayList<>());
              pathList.add(path);
            }

          } catch (IllegalPathException ignored) {
            // won't reach here
          }
        }
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  // This is used for rollback template unset operation. The provided template will be directly
  // added to pathSetTemplateMap without any processing on pathPreSetTemplateMap
  public void addTemplateSetInfo(byte[] templateSetInfo) {
    if (templateSetInfo == null) {
      return;
    }
    readWriteLock.writeLock().lock();
    try {
      ByteBuffer buffer = ByteBuffer.wrap(templateSetInfo);

      Map<Template, List<String>> parsedTemplateSetInfo =
          TemplateInternalRPCUtil.parseAddTemplateSetInfoBytes(buffer);
      for (Map.Entry<Template, List<String>> entry : parsedTemplateSetInfo.entrySet()) {
        Template template = entry.getKey();
        int templateId = template.getId();
        templateIdMap.put(templateId, template);
        templateNameMap.put(template.getName(), templateId);

        for (String pathSetTemplate : entry.getValue()) {
          try {
            PartialPath path = new PartialPath(pathSetTemplate);
            pathSetTemplateMap.put(path, templateId);
            maxMountDepth = Math.max(maxMountDepth, path.getNodes().length);
            templateSetOnPathsMap
                .computeIfAbsent(templateId, integer -> new ArrayList<>())
                .add(path);
          } catch (IllegalPathException ignored) {
            // won't happen
          }
        }
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalidateTemplateSetInfo(byte[] templateSetInfo) {
    if (templateSetInfo == null) {
      return;
    }
    readWriteLock.writeLock().lock();
    try {
      ByteBuffer buffer = ByteBuffer.wrap(templateSetInfo);
      Pair<Integer, String> parsedInfo =
          TemplateInternalRPCUtil.parseInvalidateTemplateSetInfoBytes(buffer);
      int templateId = parsedInfo.left;
      String pathSetTemplate = parsedInfo.right;
      try {
        PartialPath path = new PartialPath(pathSetTemplate);

        pathSetTemplateMap.remove(path);
        if (templateSetOnPathsMap.containsKey(templateId)) {
          templateSetOnPathsMap.get(templateId).remove(path);
          if (templateSetOnPathsMap.get(templateId).isEmpty()) {
            templateSetOnPathsMap.remove(templateId);
          }
        }

        pathPreSetTemplateMap.remove(path);
        if (templatePreSetOnPathsMap.containsKey(templateId)) {
          templatePreSetOnPathsMap.get(templateId).remove(path);
          if (templatePreSetOnPathsMap.get(templateId).isEmpty()) {
            templatePreSetOnPathsMap.remove(templateId);
          }
        }

        if (!templateSetOnPathsMap.containsKey(templateId)
            && !templatePreSetOnPathsMap.containsKey(templateId)) {
          // such template is useless on DataNode since no related set/preset path
          Template template = templateIdMap.remove(templateId);
          templateNameMap.remove(template.getName());
        }
      } catch (IllegalPathException ignored) {

      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void addTemplatePreSetInfo(byte[] templateSetInfo) {
    if (templateSetInfo == null) {
      return;
    }
    readWriteLock.writeLock().lock();
    try {
      ByteBuffer buffer = ByteBuffer.wrap(templateSetInfo);

      Map<Template, List<String>> parsedTemplateSetInfo =
          TemplateInternalRPCUtil.parseAddTemplateSetInfoBytes(buffer);
      for (Map.Entry<Template, List<String>> entry : parsedTemplateSetInfo.entrySet()) {
        Template template = entry.getKey();
        templateIdMap.put(template.getId(), template);
        templateNameMap.put(template.getName(), template.getId());

        for (String pathSetTemplate : entry.getValue()) {
          try {
            PartialPath path = new PartialPath(pathSetTemplate);
            pathPreSetTemplateMap.put(path, template.getId());
            Set<PartialPath> pathList =
                templatePreSetOnPathsMap.computeIfAbsent(
                    template.getId(), integer -> new HashSet<>());
            pathList.add(path);
          } catch (IllegalPathException ignored) {
            // won't happen
          }
        }
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void commitTemplatePreSetInfo(byte[] templateSetInfo) {
    if (templateSetInfo == null) {
      return;
    }
    readWriteLock.writeLock().lock();
    try {
      ByteBuffer buffer = ByteBuffer.wrap(templateSetInfo);

      Map<Template, List<String>> parsedTemplateSetInfo =
          TemplateInternalRPCUtil.parseAddTemplateSetInfoBytes(buffer);
      for (Map.Entry<Template, List<String>> entry : parsedTemplateSetInfo.entrySet()) {
        Template template = entry.getKey();
        int templateId = template.getId();
        templateIdMap.put(templateId, template);
        templateNameMap.put(template.getName(), templateId);

        for (String pathSetTemplate : entry.getValue()) {
          try {
            PartialPath path = new PartialPath(pathSetTemplate);
            pathSetTemplateMap.put(path, templateId);
            maxMountDepth = Math.max(maxMountDepth, path.getNodes().length);
            templateSetOnPathsMap
                .computeIfAbsent(templateId, integer -> new ArrayList<>())
                .add(path);

            pathPreSetTemplateMap.remove(path);
            templatePreSetOnPathsMap.get(templateId).remove(path);
            if (templatePreSetOnPathsMap.get(templateId).isEmpty()) {
              templatePreSetOnPathsMap.remove(templateId);
            }
          } catch (IllegalPathException ignored) {
            // won't happen
          }
        }
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void updateTemplateInfo(byte[] templateInfo) {
    Template template =
        TemplateInternalRPCUtil.parseUpdateTemplateInfoBytes(ByteBuffer.wrap(templateInfo));
    updateTemplateInfo(template);
  }

  public void updateTemplateInfo(Template template) {
    readWriteLock.writeLock().lock();
    try {
      templateIdMap.put(template.getId(), template);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalid(String database) {
    readWriteLock.writeLock().lock();
    try {
      for (PartialPath fullPath : pathSetTemplateMap.keySet()) {
        if (fullPath.startsWith(database)) {
          int templateId = pathSetTemplateMap.remove(fullPath);
          templateSetOnPathsMap.get(templateId).remove(fullPath);
          if (templateSetOnPathsMap.get(templateId).size() == 0
              && (!templatePreSetOnPathsMap.containsKey(templateId)
                  || templatePreSetOnPathsMap.get(templateId).size() == 0)) {
            templateSetOnPathsMap.remove(templateId);
            templatePreSetOnPathsMap.remove(templateId);
            Template template = templateIdMap.remove(templateId);
            templateNameMap.remove(template.getName());
          }
        }
      }
      for (PartialPath fullPath : pathPreSetTemplateMap.keySet()) {
        if (fullPath.startsWith(database)) {
          int templateId = pathPreSetTemplateMap.remove(fullPath);
          templatePreSetOnPathsMap.get(templateId).remove(fullPath);
          if ((!templateSetOnPathsMap.containsKey(templateId)
                  || templateSetOnPathsMap.get(templateId).size() == 0)
              && templatePreSetOnPathsMap.get(templateId).size() == 0) {
            templateSetOnPathsMap.remove(templateId);
            templatePreSetOnPathsMap.remove(templateId);
            Template template = templateIdMap.remove(templateId);
            templateNameMap.remove(template.getName());
          }
        }
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public Integer getTemplateId(String templateName) {
    return templateNameMap.get(templateName);
  }

  @TestOnly
  public void putTemplate(Template template) {
    templateIdMap.put(template.getId(), template);
    templateNameMap.put(template.getName(), template.getId());
  }

  public void clear() {
    templateIdMap.clear();
    templateNameMap.clear();
    pathSetTemplateMap.clear();
    maxMountDepth = 0;
    templateSetOnPathsMap.clear();
    pathPreSetTemplateMap.clear();
    templatePreSetOnPathsMap.clear();
  }
}
