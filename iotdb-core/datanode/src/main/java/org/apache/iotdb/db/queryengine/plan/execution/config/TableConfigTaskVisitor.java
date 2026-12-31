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

package org.apache.iotdb.db.queryengine.plan.execution.config;

import org.apache.iotdb.common.rpc.thrift.Model;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.auth.entity.User;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.executable.ExecutableManager;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DataType;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QualifiedName;
import org.apache.iotdb.commons.queryengine.plan.relational.type.TypeManager;
import org.apache.iotdb.commons.queryengine.plan.relational.type.TypeNotFoundException;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.db.audit.DNAuditLogger;
import org.apache.iotdb.db.audit.PasswordChangeAuditContext;
import org.apache.iotdb.db.audit.PasswordChangeAuditTask;
import org.apache.iotdb.db.audit.UserRoleModificationAuditContext;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.CreateFunctionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.CreatePipePluginTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.DropFunctionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.DropPipePluginTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.RemoveAINodeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.RemoveConfigNodeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.RemoveDataNodeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowAvailableUrlsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowClusterIdTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowClusterTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowCreateContinuousQueryTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowCreateFunctionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowCreatePipePluginTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowCreateTriggerTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowFunctionsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowPipePluginsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowRegionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowVariablesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.CreateModelTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.CreateTuningTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.DropModelTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.LoadModelTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.ShowAIDevicesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.ShowLoadedModelsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.ShowModelsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ai.UnloadModelTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.externalservice.CreateExternalServiceTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.externalservice.DropExternalServiceTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.externalservice.StartExternalServiceTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.externalservice.StopExternalServiceTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.region.ExtendRegionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.region.MigrateRegionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.region.ReconstructRegionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.region.RemoveRegionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterColumnDataTypeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterDBTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableAddColumnTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableCommentColumnTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableCommentTableTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableDropColumnTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableRenameColumnTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableRenameTableTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableSetColumnPropertiesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AlterTableSetPropertiesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ClearCacheTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CountDBTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateTableTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateTableViewTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.DeleteDeviceTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.DescribeTableDetailsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.DescribeTableTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.DropDBTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.DropTableTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.RelationalAuthorizerTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowAINodesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowConfigNodesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowCreateDatabaseTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowCreatePipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowCreateTableTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowCreateViewTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowDBTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowDataNodesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowTablesDetailsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowTablesTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.UseDBTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.DeallocateTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.PrepareTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.SetSqlDialectTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.ShowCurrentDatabaseTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.ShowCurrentSqlDialectTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.ShowCurrentTimestampTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.ShowCurrentUserTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.ShowVersionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.FlushTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.KillQueryTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.LoadConfigurationTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.SetConfigurationTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.SetSystemStatusTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.ShowConfigurationTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.StartRepairDataTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.StopRepairDataTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe.AlterPipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe.CreatePipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe.DropPipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe.ShowPipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe.StartPipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe.StopPipeTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.AlterTopicTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.CreateTopicTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.DropSubscriptionTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.DropTopicTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.ShowCreateTopicTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.ShowSubscriptionsTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.sys.subscription.ShowTopicsTask;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analyzer;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.StatementAnalyzerFactory;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableHeaderSchemaValidator;
import org.apache.iotdb.db.queryengine.plan.relational.security.AccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AddColumn;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AlterColumnDataType;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AlterDB;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AlterPipe;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AlterTopic;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AstVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ClearCache;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ColumnDefinition;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CountDB;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateDB;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateExternalService;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateFunction;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateModel;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreatePipe;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreatePipePlugin;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateTable;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateTopic;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateTraining;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateView;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DatabaseStatement;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Deallocate;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DeleteDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DescribeTable;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropColumn;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropDB;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropExternalService;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropFunction;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropModel;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropPipe;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropPipePlugin;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropSubscription;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropTable;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropTopic;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ExtendRegion;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Flush;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.KillQuery;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.LoadConfiguration;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.LoadModel;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.MigrateRegion;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Prepare;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Property;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ReconstructRegion;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RelationalAuthorStatement;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RemoveAINode;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RemoveConfigNode;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RemoveDataNode;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RemoveRegion;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RenameColumn;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.RenameTable;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetColumnComment;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetColumnProperties;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetConfiguration;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetProperties;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetSqlDialect;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetSystemStatus;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetTableComment;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowAIDevices;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowAINodes;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowAvailableUrls;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCluster;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowClusterId;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowConfigNodes;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowConfiguration;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateContinuousQuery;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateDatabase;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateFunction;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreatePipe;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreatePipePlugin;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateTopic;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateTrigger;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCurrentDatabase;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCurrentSqlDialect;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCurrentTimestamp;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCurrentUser;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDB;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDataNodes;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowFunctions;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowLoadedModels;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowModels;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowPipePlugins;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowPipes;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowRegions;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowSubscriptions;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowTables;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowTopics;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowVariables;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowVersion;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.StartExternalService;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.StartPipe;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.StartRepairData;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.StopExternalService;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.StopPipe;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.StopRepairData;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.UnloadModel;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Use;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ViewFieldDefinition;
import org.apache.iotdb.db.queryengine.plan.relational.sql.rewrite.StatementRewrite;
import org.apache.iotdb.db.queryengine.plan.relational.type.AuthorRType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DatabaseSchemaStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.RemoveAINodeStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.RemoveConfigNodeStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.RemoveDataNodeStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.ShowClusterStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.ShowRegionStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.FlushStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.LoadConfigurationStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.SetConfigurationStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.SetSystemStatusStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.ShowConfigurationStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.StartRepairDataStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.StopRepairDataStatement;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.subscription.columnfilter.ColumnFilterParser;
import org.apache.iotdb.db.subscription.tagfilter.TagFilterParser;
import org.apache.iotdb.isession.util.TableModelDatabaseUtils;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static org.apache.iotdb.commons.conf.IoTDBConstant.TTL_INFINITE;
import static org.apache.iotdb.commons.executable.ExecutableManager.getUnTrustedUriErrorMsg;
import static org.apache.iotdb.commons.executable.ExecutableManager.isUriTrusted;
import static org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager.getTSDataType;
import static org.apache.iotdb.commons.queryengine.plan.relational.type.TypeSignatureTranslator.toTypeSignature;
import static org.apache.iotdb.commons.schema.table.TsTable.NEED_LAST_CACHE_PROPERTY;
import static org.apache.iotdb.commons.schema.table.TsTable.TABLE_ALLOWED_PROPERTIES;
import static org.apache.iotdb.commons.schema.table.TsTable.TIME_COLUMN_NAME;
import static org.apache.iotdb.commons.schema.table.TsTable.TTL_PROPERTY;
import static org.apache.iotdb.db.i18n.DataNodeQueryMessages.EXCEPTION_AUTO_SYNC_SCHEMA_IS_ONLY_SUPPORTED_BY_TREE_TO_TABLE_VIEWS_C6586215;
import static org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.AbstractDatabaseTask.NEED_LAST_CACHE_KEY;
import static org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask.MAX_DATA_REGION_GROUP_NUM_KEY;
import static org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask.MAX_SCHEMA_REGION_GROUP_NUM_KEY;
import static org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask.TIME_PARTITION_INTERVAL_KEY;
import static org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask.TTL_KEY;
import static org.apache.iotdb.isession.util.TableModelDatabaseUtils.MAX_DATABASE_NAME_LENGTH;
import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateFuture;

public class TableConfigTaskVisitor implements AstVisitor<IConfigTask, MPPQueryContext> {

  public static final String DATABASE_NOT_SPECIFIED =
      DataNodeQueryMessages.EXCEPTION_DATABASE_IS_NOT_SPECIFIED_616923CA;

  private static final ColumnFilterParser COLUMN_FILTER_PARSER = new ColumnFilterParser();
  private static final TagFilterParser TAG_FILTER_PARSER = new TagFilterParser();

  private static final Set<String> PIPE_AUTHENTICATION_KEYS =
      Set.of(
          PipeSourceConstant.SOURCE_KEY,
          PipeSourceConstant.EXTRACTOR_KEY,
          PipeSinkConstant.SINK_KEY,
          PipeSinkConstant.CONNECTOR_KEY,
          "user",
          "username",
          "user-id",
          "password");

  private final IClientSession clientSession;

  private final Metadata metadata;

  private final AccessControl accessControl;

  private final TypeManager typeManager;

  public TableConfigTaskVisitor(
      final IClientSession clientSession,
      final Metadata metadata,
      final AccessControl accessControl,
      final TypeManager typeManager) {
    this.clientSession = clientSession;
    this.metadata = metadata;
    this.accessControl = accessControl;
    this.typeManager = typeManager;
  }

  @Override
  public IConfigTask visitNode(final Node node, final MPPQueryContext context) {
    throw new UnsupportedOperationException(
        String.format(
            DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_STATEMENT_TYPE_S_FBCA7305,
            node.getClass().getName()));
  }

  @Override
  public IConfigTask visitCreateDB(final CreateDB node, final MPPQueryContext context) {
    accessControl.checkCanCreateDatabase(
        context.getSession().getUserName(), node.getDbName(), context);
    return visitDatabaseStatement(node, context);
  }

  @Override
  public IConfigTask visitAlterDB(final AlterDB node, final MPPQueryContext context) {
    accessControl.checkCanAlterDatabase(
        context.getSession().getUserName(), node.getDbName(), context);
    return visitDatabaseStatement(node, context);
  }

  private IConfigTask visitDatabaseStatement(
      final DatabaseStatement node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);

    final TDatabaseSchema schema = new TDatabaseSchema();
    schema.setIsTableModel(true);

    final String dbName = node.getDbName();
    validateDatabaseName(dbName);

    schema.setName(dbName);

    for (final Property property : node.getProperties()) {
      final String key = property.getName().getValue().toLowerCase(Locale.ENGLISH);
      if (property.isSetToDefault()) {
        switch (key) {
          case TIME_PARTITION_INTERVAL_KEY:
          case MAX_SCHEMA_REGION_GROUP_NUM_KEY:
          case MAX_DATA_REGION_GROUP_NUM_KEY:
            break;
          case TTL_KEY:
            if (node.getType() == DatabaseSchemaStatement.DatabaseSchemaStatementType.ALTER) {
              schema.setTTL(Long.MAX_VALUE);
            }
            break;
          case NEED_LAST_CACHE_KEY:
            if (node.getType() == DatabaseSchemaStatement.DatabaseSchemaStatementType.ALTER) {
              schema.setNeedLastCache(true);
            }
            break;
          default:
            throw new SemanticException(
                DataNodeQueryMessages.UNSUPPORTED_DATABASE_PROPERTY_KEY + key);
        }
        continue;
      }

      final Object value = property.getNonDefaultValue();

      switch (key) {
        case TTL_KEY:
          final Optional<String> strValue = parseStringFromLiteralIfBinary(value);
          if (strValue.isPresent()) {
            if (!strValue.get().equalsIgnoreCase(TTL_INFINITE)) {
              throw new SemanticException(
                  DataNodeQueryMessages.TTL_VALUE_MUST_BE_INF_OR_A_LONG_LITERAL_BUT_NOW_IS + value);
            }
            if (node.getType() == DatabaseSchemaStatement.DatabaseSchemaStatementType.ALTER) {
              schema.setTTL(Long.MAX_VALUE);
            }
            break;
          }
          schema.setTTL(parseLongFromLiteral(value, TTL_KEY));
          break;
        case TIME_PARTITION_INTERVAL_KEY:
          schema.setTimePartitionInterval(parseLongFromLiteral(value, TIME_PARTITION_INTERVAL_KEY));
          break;
        case MAX_SCHEMA_REGION_GROUP_NUM_KEY:
          schema.setMaxSchemaRegionGroupNum(
              parseIntFromLiteral(value, MAX_SCHEMA_REGION_GROUP_NUM_KEY));
          break;
        case MAX_DATA_REGION_GROUP_NUM_KEY:
          schema.setMaxDataRegionGroupNum(
              parseIntFromLiteral(value, MAX_DATA_REGION_GROUP_NUM_KEY));
          break;
        case NEED_LAST_CACHE_KEY:
          schema.setNeedLastCache(parseBooleanFromLiteral(value, NEED_LAST_CACHE_KEY));
          break;
        default:
          throw new SemanticException(
              DataNodeQueryMessages.UNSUPPORTED_DATABASE_PROPERTY_KEY + key);
      }
    }
    return node.getType() == DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE
        ? new CreateDBTask(schema, node.exists())
        : new AlterDBTask(schema, node.exists());
  }

  @Override
  public IConfigTask visitUse(final Use node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkCanShowOrUseDatabase(
        context.getSession().getUserName(), node.getDatabaseId().getValue(), context);
    return new UseDBTask(node, clientSession);
  }

  @Override
  public IConfigTask visitDropDB(final DropDB node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkCanDropDatabase(
        context.getSession().getUserName(), node.getDbName().getValue(), context);
    return new DropDBTask(node, clientSession);
  }

  @Override
  public IConfigTask visitShowDB(final ShowDB node, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowDBTask(
        node,
        databaseName ->
            canShowDB(accessControl, context.getSession().getUserName(), databaseName, context));
  }

  @Override
  public IConfigTask visitShowCreateDatabase(
      final ShowCreateDatabase node, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkCanShowOrUseDatabase(
        context.getSession().getUserName(), node.getDatabase(), context);
    return new ShowCreateDatabaseTask(node.getDatabase());
  }

  @Override
  public IConfigTask visitCountDB(final CountDB node, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new CountDBTask(
        node,
        databaseName ->
            canShowDB(accessControl, context.getSession().getUserName(), databaseName, context));
  }

  public static boolean canShowDB(
      final AccessControl accessControl,
      final String userName,
      final String databaseName,
      IAuditEntity auditEntity) {
    try {
      accessControl.checkCanShowOrUseDatabase(userName, databaseName, auditEntity);
      return true;
    } catch (final AccessDeniedException e) {
      return false;
    }
  }

  @Override
  public IConfigTask visitShowCluster(
      final ShowCluster showCluster, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    ShowClusterStatement treeStatement = new ShowClusterStatement();
    treeStatement.setDetails(showCluster.getDetails().orElse(false));
    return new ShowClusterTask(treeStatement);
  }

  @Override
  public IConfigTask visitShowRegions(
      final ShowRegions showRegions, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    final ShowRegionStatement treeStatement = new ShowRegionStatement();
    treeStatement.setRegionType(showRegions.getRegionType());
    treeStatement.setDatabases(
        Objects.nonNull(showRegions.getDatabase())
            ? Collections.singletonList(new PartialPath(new String[] {showRegions.getDatabase()}))
            : null);
    treeStatement.setNodeIds(showRegions.getNodeIds());
    return new ShowRegionTask(treeStatement, true);
  }

  @Override
  public IConfigTask visitRemoveDataNode(
      final RemoveDataNode removeDataNode, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    final RemoveDataNodeStatement treeStatement =
        new RemoveDataNodeStatement(removeDataNode.getNodeIds());
    return new RemoveDataNodeTask(treeStatement);
  }

  @Override
  public IConfigTask visitRemoveConfigNode(
      final RemoveConfigNode removeConfigNode, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    final RemoveConfigNodeStatement treeStatement =
        new RemoveConfigNodeStatement(removeConfigNode.getNodeId());
    return new RemoveConfigNodeTask(treeStatement);
  }

  @Override
  public IConfigTask visitRemoveAINode(
      final RemoveAINode removeAINode, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    return new RemoveAINodeTask(new RemoveAINodeStatement());
  }

  @Override
  public IConfigTask visitShowDataNodes(
      final ShowDataNodes showDataNodesStatement, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowDataNodesTask();
  }

  @Override
  public IConfigTask visitShowAvailableUrls(
      final ShowAvailableUrls showAvailableUrls, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    DNAuditLogger.getInstance()
        .recordObjectAuthenticationAuditLog(
            context.setAuditLogOperation(AuditLogOperation.QUERY).setResult(true), () -> "");
    return new ShowAvailableUrlsTask();
  }

  @Override
  public IConfigTask visitShowConfigNodes(
      final ShowConfigNodes showConfigNodesStatement, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowConfigNodesTask();
  }

  @Override
  public IConfigTask visitShowAINodes(
      final ShowAINodes showAINodesStatement, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowAINodesTask();
  }

  @Override
  public IConfigTask visitClearCache(
      final ClearCache clearCacheStatement, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ClearCacheTask(clearCacheStatement);
  }

  @Override
  public IConfigTask visitCreateTable(final CreateTable node, final MPPQueryContext context) {
    final Pair<String, TsTable> databaseTablePair = parseTable4CreateTableOrView(node, context);
    return new CreateTableTask(
        databaseTablePair.getRight(), databaseTablePair.getLeft(), node.isIfNotExists());
  }

  @Override
  public IConfigTask visitCreateView(final CreateView node, final MPPQueryContext context) {
    validateTreeViewProperties(node.getProperties());
    final Pair<String, TsTable> databaseTablePair = parseTable4CreateTableOrView(node, context);
    final TsTable table = databaseTablePair.getRight();
    accessControl.checkCanCreateViewFromTreePath(node.getPrefixPath(), context);
    final String msg = TreeViewSchema.setPathPattern(table, node.getPrefixPath());
    if (Objects.nonNull(msg)) {
      throw new SemanticException(msg);
    }
    if (node.isRestrict()) {
      TreeViewSchema.setRestrict(table);
    }
    return new CreateTableViewTask(
        databaseTablePair.getRight(), databaseTablePair.getLeft(), node.isReplace());
  }

  private Pair<String, TsTable> parseTable4CreateTableOrView(
      final CreateTable node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getName());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();
    context.setDatabase(database);
    accessControl.checkCanCreateTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    final TsTable table = new TsTable(tableName);
    table.setProps(convertPropertiesToMap(node.getProperties(), false, node instanceof CreateView));
    if (Objects.nonNull(node.getComment())) {
      table.addProp(TsTable.COMMENT_KEY, node.getComment());
    }

    // check if the time column has been specified
    long timeColumnCount =
        node.getElements().stream()
            .filter(
                columnDefinition ->
                    columnDefinition.getColumnCategory() == TsTableColumnCategory.TIME)
            .count();
    if (timeColumnCount > 1) {
      throw new SemanticException(DataNodeQueryMessages.A_TABLE_CANNOT_HAVE_MORE_THAN_ONE_TIME);
    }
    if (timeColumnCount == 0) {
      // append the time column with default name "time" if user do not specify the time column
      table.addColumnSchema(new TimeColumnSchema(TIME_COLUMN_NAME, TSDataType.TIMESTAMP));
    }

    // TODO: Place the check at statement analyzer
    final Set<String> sourceNameSet = new HashSet<>();
    boolean hasObject = false;
    for (final ColumnDefinition columnDefinition : node.getElements()) {
      final TsTableColumnCategory category = columnDefinition.getColumnCategory();
      final String columnName = columnDefinition.getName().getValue();
      final TSDataType dataType = getDataType(columnDefinition.getType());
      if (node instanceof CreateView && dataType == TSDataType.VARIANT) {
        throw new SemanticException(
            DataNodeQueryMessages.VARIANT_COLUMN_NOT_ALLOWED_IN_VIEW_BE5AA71C);
      }
      hasObject |= dataType == TSDataType.OBJECT;
      final String comment = columnDefinition.getComment();

      if (table.getColumnSchema(columnName) != null) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.COLUMNS_IN_TABLE_SHALL_NOT_SHARE_THE_SAME_NAME_S,
                columnName));
      }

      //  allow the user create time column
      if (category == TsTableColumnCategory.TIME) {
        validateAndGenerateTimeColumn(columnName, dataType, comment, table);
        continue;
      }

      final TsTableColumnSchema schema =
          TableHeaderSchemaValidator.generateColumnSchema(
              category,
              columnName,
              dataType,
              comment,
              columnDefinition instanceof ViewFieldDefinition
                      && Objects.nonNull(((ViewFieldDefinition) columnDefinition).getFrom())
                  ? ((ViewFieldDefinition) columnDefinition).getFrom().getValue()
                  : null);
      if (!sourceNameSet.add(TreeViewSchema.getSourceName(schema))) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.THE_DUPLICATED_SOURCE_MEASUREMENT_S_IS_UNSUPPORTED_YET,
                TreeViewSchema.getSourceName(schema)));
      }
      table.addColumnSchema(schema);
    }
    if (hasObject) {
      try {
        table.checkTableNameAndObjectNames4Object();
      } catch (final MetadataException e) {
        throw new SemanticException(e.getMessage(), e.getErrorCode());
      }
    }
    return new Pair<>(database, table);
  }

  private void validateAndGenerateTimeColumn(
      final String columnName,
      final TSDataType dataType,
      final String comment,
      final TsTable table) {

    if (dataType == TSDataType.TIMESTAMP) {
      final TsTableColumnSchema timeColumnSchema =
          new TimeColumnSchema(columnName, TSDataType.TIMESTAMP);
      if (Objects.nonNull(comment)) {
        timeColumnSchema.getProps().put(TsTable.COMMENT_KEY, comment);
      }
      table.addColumnSchema(timeColumnSchema);

    } else {
      throw new SemanticException(DataNodeQueryMessages.THE_TIME_COLUMN_S_TYPE_SHALL_BE_TIMESTAMP);
    }
  }

  @Override
  public IConfigTask visitAlterColumnDataType(AlterColumnDataType node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTableName());
    final String columnName = node.getColumnName().getValue();
    final DataType dataType = node.getDataType();
    final boolean ifTableExists = node.isIfTableExists();
    final boolean ifColumnExists = node.isIfColumnExists();
    accessControl.checkCanAlterTable(
        context.getSession().getUserName(),
        new QualifiedObjectName(databaseTablePair.getLeft(), databaseTablePair.getRight()),
        context);
    return new AlterColumnDataTypeTask(
        databaseTablePair.getLeft(),
        databaseTablePair.getRight(),
        context.getQueryId().getId(),
        ifTableExists,
        ifColumnExists,
        columnName,
        getDataType(dataType),
        node.isView());
  }

  @Override
  public IConfigTask visitRenameTable(final RenameTable node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getSource());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    final String newName = node.getTarget().getValue();
    if (tableName.equals(newName)) {
      throw new SemanticException(DataNodeQueryMessages.THE_TABLE_S_OLD_NAME_SHALL_NOT_BE);
    }

    return new AlterTableRenameTableTask(
        database,
        tableName,
        context.getQueryId().getId(),
        node.getTarget().getValue(),
        node.tableIfExists(),
        node.isView());
  }

  @Override
  public IConfigTask visitAddColumn(final AddColumn node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTableName());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    final ColumnDefinition definition = node.getColumn();
    if (definition.getColumnCategory() == TsTableColumnCategory.TIME) {
      throw new SemanticException(DataNodeQueryMessages.ADDING_TIME_COLUMN_IS_NOT_SUPPORTED);
    }
    final TSDataType dataType = getDataType(definition.getType());
    if (node.isView() && dataType == TSDataType.VARIANT) {
      throw new SemanticException(
          DataNodeQueryMessages.VARIANT_COLUMN_NOT_ALLOWED_IN_VIEW_BE5AA71C);
    }
    return new AlterTableAddColumnTask(
        database,
        tableName,
        Collections.singletonList(
            TableHeaderSchemaValidator.generateColumnSchema(
                definition.getColumnCategory(),
                definition.getName().getValue(),
                dataType,
                definition.getComment(),
                definition instanceof ViewFieldDefinition
                        && Objects.nonNull(((ViewFieldDefinition) definition).getFrom())
                    ? ((ViewFieldDefinition) definition).getFrom().getValue()
                    : null)),
        context.getQueryId().getId(),
        node.tableIfExists(),
        node.columnIfNotExists(),
        node.isView());
  }

  @Override
  public IConfigTask visitRenameColumn(final RenameColumn node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTable());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    final String oldName = node.getSource().getValue();
    final String newName = node.getTarget().getValue();
    if (oldName.equals(newName)) {
      throw new SemanticException(DataNodeQueryMessages.THE_COLUMN_S_OLD_NAME_SHALL_NOT_BE);
    }

    return new AlterTableRenameColumnTask(
        database,
        tableName,
        node.getSource().getValue(),
        node.getTarget().getValue(),
        context.getQueryId().getId(),
        node.tableIfExists(),
        node.columnIfExists(),
        node.isView());
  }

  @Override
  public IConfigTask visitDropColumn(final DropColumn node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTable());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    return new AlterTableDropColumnTask(
        database,
        tableName,
        node.getField().getValue(),
        context.getQueryId().getId(),
        node.tableIfExists(),
        node.columnIfExists(),
        node.isView());
  }

  @Override
  public IConfigTask visitSetColumnProperties(
      final SetColumnProperties node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTableName());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();
    final QualifiedObjectName table = new QualifiedObjectName(database, tableName);

    accessControl.checkCanAlterTable(context.getSession().getUserName(), table, context);

    if (!metadata.tableExists(table)) {
      if (node.tableIfExists()) {
        return configTaskExecutor ->
            immediateFuture(new ConfigTaskResult(TSStatusCode.SUCCESS_STATUS));
      }
      if (!DataNodeTableCache.getInstance().isDatabaseExist(database)) {
        throw new SemanticException(
            new org.apache.iotdb.commons.exception.IoTDBException(
                String.format(DataNodeQueryMessages.UNKNOWN_DATABASE, database),
                TSStatusCode.DATABASE_NOT_EXIST.getStatusCode()));
      }
    }

    return new AlterTableSetColumnPropertiesTask(
        database,
        tableName,
        node.getColumnName().getValue(),
        convertColumnPropertiesToMap(node.getProperties(), true),
        context.getQueryId().getId(),
        node.tableIfExists(),
        node.columnIfExists());
  }

  @Override
  public IConfigTask visitSetProperties(final SetProperties node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getName());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    final boolean isTreeView = node.getType() == SetProperties.Type.TREE_VIEW;
    if (isTreeView) {
      validateTreeViewProperties(node.getProperties());
    }
    return new AlterTableSetPropertiesTask(
        database,
        tableName,
        convertPropertiesToMap(node.getProperties(), true, isTreeView),
        context.getQueryId().getId(),
        node.ifExists(),
        isTreeView);
  }

  @Override
  public IConfigTask visitSetTableComment(
      final SetTableComment node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTableName());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    return new AlterTableCommentTableTask(
        database,
        tableName,
        context.getQueryId().getId(),
        node.ifExists(),
        node.getComment(),
        node.isView());
  }

  @Override
  public IConfigTask visitSetColumnComment(
      final SetColumnComment node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTable());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanAlterTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    return new AlterTableCommentColumnTask(
        database,
        tableName,
        node.getField().getValue(),
        context.getQueryId().getId(),
        node.tableIfExists(),
        node.columnIfExists(),
        node.getComment());
  }

  public static void validateDatabaseName(final String dbName) throws SemanticException {
    if (!TableModelDatabaseUtils.isValidDatabaseName(dbName, MAX_DATABASE_NAME_LENGTH)) {
      throw new SemanticException(
          new IllegalPathException(
              dbName,
              dbName != null && dbName.length() > MAX_DATABASE_NAME_LENGTH
                  ? DataNodeQueryMessages.THE_LENGTH_OF_DATABASE_NAME_SHALL_NOT_EXCEED
                      + MAX_DATABASE_NAME_LENGTH
                  : DataNodeQueryMessages
                      .THE_DATABASE_NAME_CAN_ONLY_CONTAIN_ENGLISH_OR_CHINESE_CHARACTERS_NUMBERS_BACKTICKS_AND));
    }
  }

  public Pair<String, String> splitQualifiedName(final QualifiedName name) {
    String database = clientSession.getDatabaseName();
    if (name.getPrefix().isPresent()) {
      database = name.getPrefix().get().toString();
    }
    if (database == null) {
      throw new SemanticException(DATABASE_NOT_SPECIFIED);
    }
    return new Pair<>(database, name.getSuffix());
  }

  private void validateTreeViewProperties(final List<Property> propertyList) {
    for (final Property property : propertyList) {
      final String key = property.getName().getValue().toLowerCase(Locale.ENGLISH);
      if (NEED_LAST_CACHE_PROPERTY.equals(key)) {
        throw new SemanticException(TreeViewSchema.UNSUPPORTED_NEED_LAST_CACHE_PROPERTY);
      }
    }
  }

  /**
   * Converts the property assignments of a CREATE TABLE/VIEW or a SET PROPERTIES statement into the
   * props of the TsTable.
   *
   * @param propertyList the property assignments to convert
   * @param serializeDefault whether a property assigned {@code DEFAULT} shall be kept in the result
   *     as a null value, which resets the property, instead of being dropped
   * @param allowAutoSyncSchema whether the statement targets a tree to table view, the only kind of
   *     table whose schema can be synchronized from a tree path prefix
   */
  private Map<String, String> convertPropertiesToMap(
      final List<Property> propertyList,
      final boolean serializeDefault,
      final boolean allowAutoSyncSchema) {
    final Map<String, String> map = new HashMap<>();
    final Set<String> deduplicate = new HashSet<>();
    for (final Property property : propertyList) {
      final String key = property.getName().getValue().toLowerCase(Locale.ENGLISH);
      if (!deduplicate.add(key)) {
        throw new SemanticException(DataNodeQueryMessages.DUPLICATED_PROPERTY + key);
      }
      if (TABLE_ALLOWED_PROPERTIES.contains(key)) {
        if (TsTable.AUTO_SYNC_SCHEMA.equals(key) && !allowAutoSyncSchema) {
          // A property assigned DEFAULT is dropped or reset as well, so the check covers it too
          throw new SemanticException(
              EXCEPTION_AUTO_SYNC_SCHEMA_IS_ONLY_SUPPORTED_BY_TREE_TO_TABLE_VIEWS_C6586215);
        }
        if (!property.isSetToDefault()) {
          final Expression value = property.getNonDefaultValue();
          switch (key) {
            case TTL_PROPERTY:
              final Optional<String> strValue = parseStringFromLiteralIfBinary(value);
              if (strValue.isPresent()) {
                if (!strValue.get().equalsIgnoreCase(TTL_INFINITE)) {
                  throw new SemanticException(
                      DataNodeQueryMessages.TTL_VALUE_MUST_BE_INF_OR_A_LONG_LITERAL_BUT_NOW_IS
                          + value);
                }
                map.put(key, strValue.get().toUpperCase(Locale.ENGLISH));
                continue;
              }
              map.put(key, String.valueOf(parseLongFromLiteral(value, TTL_PROPERTY)));
              break;
            case NEED_LAST_CACHE_PROPERTY:
              map.put(
                  key, String.valueOf(parseBooleanFromLiteral(value, NEED_LAST_CACHE_PROPERTY)));
              break;
            default:
              break;
          }
        } else if (serializeDefault) {
          map.put(key, null);
        }
      } else {
        throw new SemanticException(
            DataNodeQueryMessages.TABLE_PROPERTY
                + key
                + DataNodeQueryMessages.IS_CURRENTLY_NOT_ALLOWED);
      }
    }
    return map;
  }

  private Map<String, String> convertColumnPropertiesToMap(
      final List<Property> propertyList, final boolean serializeDefault) {
    final Map<String, String> map = new HashMap<>();
    final Set<String> deduplicate = new HashSet<>();
    for (final Property property : propertyList) {
      final String key = property.getName().getValue().toLowerCase(Locale.ENGLISH);
      if (!deduplicate.add(key)) {
        throw new SemanticException(DataNodeQueryMessages.DUPLICATED_PROPERTY + key);
      }
      if (!TsTable.COLUMN_ALLOWED_PROPERTIES.contains(key)) {
        throw new SemanticException(
            DataNodeQueryMessages.TABLE_PROPERTY
                + key
                + DataNodeQueryMessages.IS_CURRENTLY_NOT_ALLOWED);
      }
      if (!property.isSetToDefault()) {
        map.put(
            key,
            parseStringFromLiteralIfBinary(property.getNonDefaultValue())
                .orElseThrow(
                    () ->
                        new SemanticException(
                            DataNodeQueryMessages
                                .EXCEPTION_THE_COLUMN_PROPERTY_VALUE_MUST_BE_A_STRING_LITERAL_D6FA0250)));
      } else if (serializeDefault) {
        map.put(key, null);
      }
    }
    return map;
  }

  private TSDataType getDataType(final DataType dataType) {
    try {
      return getTSDataType(metadata.getType(toTypeSignature(dataType)));
    } catch (final TypeNotFoundException e) {
      throw new SemanticException(String.format(DataNodeQueryMessages.UNKNOWN_TYPE, dataType));
    }
  }

  @Override
  public IConfigTask visitDropTable(final DropTable node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTableName());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanDropTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    return new DropTableTask(
        database, tableName, context.getQueryId().getId(), node.isExists(), node.isView());
  }

  @Override
  public IConfigTask visitDeleteDevice(final DeleteDevice node, final MPPQueryContext context) {
    new Analyzer(
            context,
            context.getSession(),
            new StatementAnalyzerFactory(metadata, null, accessControl, typeManager),
            Collections.emptyList(),
            Collections.emptyMap(),
            StatementRewrite.NOOP,
            WarningCollector.NOOP)
        .analyze(node);

    accessControl.checkCanDeleteFromTable(
        context.getSession().getUserName(),
        new QualifiedObjectName(node.getDatabase(), node.getTableName()),
        context);
    return new DeleteDeviceTask(node, context.getQueryId().getId(), context.getSession());
  }

  @Override
  public IConfigTask visitShowTables(final ShowTables node, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    String database = clientSession.getDatabaseName();
    if (node.getDbName().isPresent()) {
      database = node.getDbName().get().getValue();
    }
    if (database == null) {
      throw new SemanticException(DATABASE_NOT_SPECIFIED);
    }
    String finalDatabase = database;
    final Predicate<String> checkCanShowTable =
        tableName ->
            canShowTable(
                accessControl,
                context.getSession().getUserName(),
                finalDatabase,
                tableName,
                context);
    return node.isDetails()
        ? new ShowTablesDetailsTask(database, checkCanShowTable)
        : new ShowTablesTask(database, checkCanShowTable);
  }

  public static boolean canShowTable(
      final AccessControl accessControl,
      final String userName,
      final String databaseName,
      final String tableName,
      IAuditEntity auditEntity) {
    try {
      accessControl.checkCanShowOrDescTable(
          userName, new QualifiedObjectName(databaseName, tableName), auditEntity);
      return true;
    } catch (final AccessDeniedException e) {
      return false;
    }
  }

  @Override
  public IConfigTask visitDescribeTable(final DescribeTable node, final MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    final Pair<String, String> databaseTablePair = splitQualifiedName(node.getTable());
    final String database = databaseTablePair.getLeft();
    final String tableName = databaseTablePair.getRight();

    accessControl.checkCanShowOrDescTable(
        context.getSession().getUserName(), new QualifiedObjectName(database, tableName), context);

    if (Boolean.TRUE.equals(node.getShowCreateView())) {
      return new ShowCreateViewTask(database, tableName);
    } else if (Boolean.FALSE.equals(node.getShowCreateView())) {
      return new ShowCreateTableTask(database, tableName);
    }
    return node.isDetails()
        ? new DescribeTableDetailsTask(database, tableName)
        : new DescribeTableTask(database, tableName);
  }

  @Override
  public IConfigTask visitFlush(final Flush node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new FlushTask(((FlushStatement) node.getInnerTreeStatement()));
  }

  @Override
  public IConfigTask visitSetConfiguration(SetConfiguration node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    SetConfigurationStatement setConfigurationStatement =
        (SetConfigurationStatement) node.getInnerTreeStatement();
    try {
      accessControl.checkMissingPrivileges(
          context.getSession().getUserName(),
          setConfigurationStatement.getNeededPrivileges(),
          context);
    } catch (IOException e) {
      DNAuditLogger.getInstance()
          .recordObjectAuthenticationAuditLog(
              context.setResult(false).setAuditLogOperation(AuditLogOperation.CONTROL), () -> "");
      throw new AccessDeniedException(DataNodeQueryMessages.FAILED_TO_CHECK_CONFIG_ITEM_PERMISSION);
    }
    setConfigurationStatement.checkSomeParametersKeepConsistentInCluster();
    return new SetConfigurationTask(setConfigurationStatement);
  }

  @Override
  public IConfigTask visitShowConfiguration(ShowConfiguration node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    ShowConfigurationStatement showConfigurationStatement =
        (ShowConfigurationStatement) node.getInnerTreeStatement();
    Collection<PrivilegeType> missingPrivileges =
        AuthorityChecker.checkUserMissingSystemPermissions(
            context.getSession().getUserName(),
            Arrays.asList(PrivilegeType.SYSTEM, PrivilegeType.SECURITY, PrivilegeType.AUDIT));
    showConfigurationStatement.setMissingPrivileges(missingPrivileges);
    return new ShowConfigurationTask(showConfigurationStatement);
  }

  @Override
  public IConfigTask visitStartRepairData(StartRepairData node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new StartRepairDataTask(((StartRepairDataStatement) node.getInnerTreeStatement()));
  }

  @Override
  public IConfigTask visitStopRepairData(StopRepairData node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new StopRepairDataTask(((StopRepairDataStatement) node.getInnerTreeStatement()));
  }

  @Override
  public IConfigTask visitLoadConfiguration(LoadConfiguration node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserIsAdmin(context.getSession().getUserEntity());
    return new LoadConfigurationTask(((LoadConfigurationStatement) node.getInnerTreeStatement()));
  }

  @Override
  public IConfigTask visitSetSystemStatus(SetSystemStatus node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new SetSystemStatusTask(((SetSystemStatusStatement) node.getInnerTreeStatement()));
  }

  private boolean parseBooleanFromLiteral(final Object value, final String name) {
    if (!(value instanceof BooleanLiteral)) {
      throw new SemanticException(
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_ARG_VALUE_MUST_BE_A_BOOLEANLITERAL_BUT_NOW_IS_ARG_VALUE_ARG_25C5FFF0,
              Objects.toString(name),
              Objects.toString((Objects.nonNull(value) ? value.getClass().getSimpleName() : null)),
              Objects.toString(value)));
    }
    return ((BooleanLiteral) value).getValue();
  }

  private Optional<String> parseStringFromLiteralIfBinary(final Object value) {
    return value instanceof Literal && ((Literal) value).getTsValue() instanceof Binary
        ? Optional.of(
            ((Binary) ((Literal) value).getTsValue()).getStringValue(TSFileConfig.STRING_CHARSET))
        : Optional.empty();
  }

  private long parseLongFromLiteral(final Object value, final String name) {
    if (!(value instanceof LongLiteral)) {
      throw new SemanticException(
          name
              + DataNodeQueryMessages.VALUE_MUST_BE_A_LONGLITERAL_BUT_NOW_IS
              + (Objects.nonNull(value) ? value.getClass().getSimpleName() : null)
              + DataNodeQueryMessages.VALUE
              + value);
    }
    final long parsedValue = ((LongLiteral) value).getParsedValue();
    if (parsedValue < 0) {
      throw new SemanticException(
          name + DataNodeQueryMessages.VALUE_MUST_BE_EQUAL_TO_OR_GREATER_THAN_0_BUT_NOW_IS + value);
    }
    return parsedValue;
  }

  private int parseIntFromLiteral(final Object value, final String name) {
    if (!(value instanceof LongLiteral)) {
      throw new SemanticException(
          name
              + DataNodeQueryMessages.VALUE_MUST_BE_A_LONGLITERAL_BUT_NOW_IS
              + (Objects.nonNull(value) ? value.getClass().getSimpleName() : null)
              + DataNodeQueryMessages.VALUE
              + value);
    }
    final long parsedValue = ((LongLiteral) value).getParsedValue();
    if (parsedValue < 0) {
      throw new SemanticException(
          name + DataNodeQueryMessages.VALUE_MUST_BE_EQUAL_TO_OR_GREATER_THAN_0_BUT_NOW_IS + value);
    } else if (parsedValue > Integer.MAX_VALUE) {
      throw new SemanticException(
          name
              + DataNodeQueryMessages.VALUE_MUST_BE_LOWER_THAN
              + Integer.MAX_VALUE
              + DataNodeQueryMessages.BUT_NOW_IS
              + value);
    }
    return (int) parsedValue;
  }

  @Override
  public IConfigTask visitCreatePipe(final CreatePipe node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);

    final Map<String, String> sourceAttributes = node.getSourceAttributes();
    final String pipeName = node.getPipeName();
    for (final String sourceAttribute : sourceAttributes.keySet()) {
      if (sourceAttribute.startsWith(SystemConstant.SYSTEM_PREFIX_KEY)) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.FAILED_TO_CREATE_PIPE_S_SETTING_S_IS_NOT_ALLOWED,
                node.getPipeName(),
                sourceAttribute));
      }
      if (sourceAttribute.startsWith(SystemConstant.AUDIT_PREFIX_KEY)) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.FAILED_TO_CREATE_PIPE_S_SETTING_S_IS_NOT_ALLOWED,
                node.getPipeName(),
                sourceAttribute));
      }
    }

    // Inject table model into the extractor attributes
    sourceAttributes.put(SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    checkAndEnrichSourceUser(
        pipeName,
        sourceAttributes,
        new UserEntity(context.getUserId(), context.getUsername(), context.getCliHostname()),
        false);
    checkAndEnrichSinkUser(
        pipeName,
        node.getSinkAttributes(),
        new UserEntity(context.getUserId(), context.getUsername(), context.getCliHostname()),
        false);

    mayChangeSourcePattern(sourceAttributes);

    return new CreatePipeTask(node);
  }

  public static void checkAndEnrichSourceUser(
      final String pipeName,
      final Map<String, String> replacedSourceAttributes,
      final UserEntity userEntity,
      final boolean isAlter) {
    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(replacedSourceAttributes));
    final String pluginName =
        sourceParameters
            .getStringOrDefault(
                Arrays.asList(PipeSourceConstant.EXTRACTOR_KEY, PipeSourceConstant.SOURCE_KEY),
                BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
            .toLowerCase();

    if (!pluginName.equals(BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
        && !pluginName.equals(BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName())) {
      return;
    }

    if (!sourceParameters.hasAnyAttributes(
        PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
        PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
        PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
        PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY,
        PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
        PipeSourceConstant.SOURCE_IOTDB_USER_ID)) {
      replacedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_USER_ID, String.valueOf(userEntity.getUserId()));
      replacedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, userEntity.getUsername());
      replacedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_CLI_HOSTNAME, userEntity.getCliHostname());
      replacedSourceAttributes.put(
          SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.TRUE.toString());
    } else if (!sourceParameters.hasAnyAttributes(
        PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY,
        PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY)) {
      throw new SemanticException(
          String.format(
              DataNodeQueryMessages
                  .FAILED_TO_S_PIPE_S_IN_IOTDB_SOURCE_PASSWORD_MUST_BE_SET_WHEN_THE_USERNAME_IS_SPECIFIED,
              isAlter ? DataNodeQueryMessages.ALTER : DataNodeQueryMessages.CREATE,
              pipeName));
    } else {
      updatePipeUserIdFromUsername(
          replacedSourceAttributes,
          sourceParameters,
          PipeSourceConstant.SOURCE_IOTDB_USER_ID,
          PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
          PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
          PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
          PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY);
    }
  }

  private static void mayChangeSourcePattern(final Map<String, String> sourceAttributes) {
    final PipeParameters sourceParameters = new PipeParameters(sourceAttributes);

    final String pluginName =
        sourceParameters
            .getStringOrDefault(
                Arrays.asList(PipeSourceConstant.EXTRACTOR_KEY, PipeSourceConstant.SOURCE_KEY),
                BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
            .toLowerCase();

    if (!pluginName.equals(BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
        && !pluginName.equals(BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName())) {
      return;
    }

    // Use lower case because database + table name are all in lower cases
    sourceParameters.computeAttributeIfExists(
        (k, v) -> v.toLowerCase(Locale.ENGLISH),
        PipeSourceConstant.EXTRACTOR_DATABASE_KEY,
        PipeSourceConstant.SOURCE_DATABASE_KEY,
        PipeSourceConstant.EXTRACTOR_DATABASE_NAME_KEY,
        PipeSourceConstant.SOURCE_DATABASE_NAME_KEY);

    sourceParameters.computeAttributeIfExists(
        (k, v) -> v.toLowerCase(Locale.ENGLISH),
        PipeSourceConstant.EXTRACTOR_TABLE_KEY,
        PipeSourceConstant.SOURCE_TABLE_KEY,
        PipeSourceConstant.EXTRACTOR_TABLE_NAME_KEY,
        PipeSourceConstant.SOURCE_TABLE_NAME_KEY);
  }

  public static void checkAndEnrichSinkUser(
      final String pipeName,
      final Map<String, String> connectorAttributes,
      final UserEntity userEntity,
      final boolean isAlter) {
    final PipeParameters connectorParameters =
        PipePluginAgent.normalizeSinkParameters(new PipeParameters(connectorAttributes));
    final String pluginName =
        connectorParameters
            .getStringOrDefault(
                Arrays.asList(PipeSinkConstant.CONNECTOR_KEY, PipeSinkConstant.SINK_KEY),
                BuiltinPipePlugin.IOTDB_THRIFT_SINK.getPipePluginName())
            .toLowerCase();

    if (!pluginName.equals(BuiltinPipePlugin.WRITE_BACK_CONNECTOR.getPipePluginName())
        && !pluginName.equals(BuiltinPipePlugin.WRITE_BACK_SINK.getPipePluginName())) {
      return;
    }

    if (!connectorParameters.hasAnyAttributes(
        PipeSinkConstant.CONNECTOR_IOTDB_USER_KEY,
        PipeSinkConstant.SINK_IOTDB_USER_KEY,
        PipeSinkConstant.CONNECTOR_IOTDB_USERNAME_KEY,
        PipeSinkConstant.SINK_IOTDB_USERNAME_KEY,
        PipeSinkConstant.CONNECTOR_IOTDB_USER_ID,
        PipeSinkConstant.SINK_IOTDB_USER_ID)) {
      connectorAttributes.put(
          PipeSinkConstant.SINK_IOTDB_USER_ID, String.valueOf(userEntity.getUserId()));
      connectorAttributes.put(PipeSinkConstant.SINK_IOTDB_USERNAME_KEY, userEntity.getUsername());
      connectorAttributes.put(
          PipeSinkConstant.SINK_IOTDB_CLI_HOSTNAME, userEntity.getCliHostname());
      connectorAttributes.put(
          SystemConstant.SINK_AUTHENTICATION_INJECTED_KEY, Boolean.TRUE.toString());
    } else if (!connectorParameters.hasAnyAttributes(
        PipeSinkConstant.CONNECTOR_IOTDB_PASSWORD_KEY, PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY)) {
      throw new SemanticException(
          String.format(
              DataNodeQueryMessages
                  .FAILED_TO_S_PIPE_S_IN_WRITE_BACK_SINK_PASSWORD_MUST_BE_SET_WHEN_THE_USERNAME_IS,
              isAlter ? DataNodeQueryMessages.ALTER : DataNodeQueryMessages.CREATE,
              pipeName));
    } else {
      updatePipeUserIdFromUsername(
          connectorAttributes,
          connectorParameters,
          PipeSinkConstant.SINK_IOTDB_USER_ID,
          PipeSinkConstant.CONNECTOR_IOTDB_USER_KEY,
          PipeSinkConstant.SINK_IOTDB_USER_KEY,
          PipeSinkConstant.CONNECTOR_IOTDB_USERNAME_KEY,
          PipeSinkConstant.SINK_IOTDB_USERNAME_KEY);
    }
  }

  @Override
  public IConfigTask visitAlterPipe(final AlterPipe node, final MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);

    final String userName = context.getSession().getUserName();
    accessControl.checkUserGlobalSysPrivilege(context);

    final String pipeName = node.getPipeName();
    final Map<String, String> extractorAttributes = node.getExtractorAttributes();
    for (final String extractorAttributeKey : extractorAttributes.keySet()) {
      if (extractorAttributeKey.startsWith(SystemConstant.SYSTEM_PREFIX_KEY)) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.FAILED_TO_ALTER_PIPE_S_MODIFYING_S_IS_NOT_ALLOWED,
                pipeName,
                extractorAttributeKey));
      }
      if (extractorAttributeKey.startsWith(SystemConstant.AUDIT_PREFIX_KEY)) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.FAILED_TO_ALTER_PIPE_S_MODIFYING_S_IS_NOT_ALLOWED,
                pipeName,
                extractorAttributeKey));
      }
    }
    // If the source is replaced, sql-dialect uses the current Alter Pipe sql-dialect. If it is
    // modified, the original sql-dialect is used.
    if (node.isReplaceAllExtractorAttributes()) {
      extractorAttributes.put(
          SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
      checkAndEnrichSourceUser(
          pipeName,
          extractorAttributes,
          new UserEntity(context.getUserId(), context.getUsername(), context.getCliHostname()),
          true);
    } else {
      markSourceAuthenticationAsExplicitIfNecessary(extractorAttributes);
    }
    mayChangeSourcePattern(extractorAttributes);

    if (node.isReplaceAllConnectorAttributes()) {
      checkAndEnrichSinkUser(
          pipeName,
          node.getConnectorAttributes(),
          new UserEntity(context.getUserId(), context.getUsername(), context.getCliHostname()),
          true);
    } else {
      markSinkAuthenticationAsExplicitIfNecessary(node.getConnectorAttributes());
    }

    return new AlterPipeTask(node, userName);
  }

  private static PipeParameters getPipeAuthenticationParameters(
      final Map<String, String> attributes) {
    // A partial update may omit the plugin name. Leave other keys to the executor, which knows
    // whether the existing plugin treats them as case-sensitive.
    if (attributes == null || attributes.isEmpty()) {
      return new PipeParameters(attributes);
    }
    final Map<String, String> parameters = new HashMap<>();
    for (final Map.Entry<String, String> entry : attributes.entrySet()) {
      final String key = entry.getKey();
      if (key != null
          && PIPE_AUTHENTICATION_KEYS.contains(
              PipeParameters.KeyReducer.reduce(key.trim().toLowerCase(Locale.ROOT)))) {
        parameters.put(key, entry.getValue());
      }
    }
    return new PipeParameters(parameters);
  }

  public static void markSourceAuthenticationAsExplicitIfNecessary(
      final Map<String, String> sourceAttributes) {
    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            getPipeAuthenticationParameters(sourceAttributes));
    if (sourceParameters.hasAnyAttributes(
        PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
        PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
        PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
        PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY,
        PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY,
        PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY,
        PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
        PipeSourceConstant.SOURCE_IOTDB_USER_ID)) {
      sourceAttributes.put(
          SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.FALSE.toString());
      updatePipeUserIdFromUsername(
          sourceAttributes,
          sourceParameters,
          PipeSourceConstant.SOURCE_IOTDB_USER_ID,
          PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
          PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
          PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
          PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY);
    }
  }

  public static void markSinkAuthenticationAsExplicitIfNecessary(
      final Map<String, String> sinkAttributes) {
    final PipeParameters sinkParameters =
        PipePluginAgent.normalizeSinkParameters(getPipeAuthenticationParameters(sinkAttributes));
    if (sinkParameters.hasAnyAttributes(
        PipeSinkConstant.CONNECTOR_IOTDB_USER_KEY,
        PipeSinkConstant.SINK_IOTDB_USER_KEY,
        PipeSinkConstant.CONNECTOR_IOTDB_USERNAME_KEY,
        PipeSinkConstant.SINK_IOTDB_USERNAME_KEY,
        PipeSinkConstant.CONNECTOR_IOTDB_PASSWORD_KEY,
        PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY,
        PipeSinkConstant.CONNECTOR_IOTDB_USER_ID,
        PipeSinkConstant.SINK_IOTDB_USER_ID)) {
      sinkAttributes.put(SystemConstant.SINK_AUTHENTICATION_INJECTED_KEY, Boolean.FALSE.toString());
      updatePipeUserIdFromUsername(
          sinkAttributes,
          sinkParameters,
          PipeSinkConstant.SINK_IOTDB_USER_ID,
          PipeSinkConstant.CONNECTOR_IOTDB_USER_KEY,
          PipeSinkConstant.SINK_IOTDB_USER_KEY,
          PipeSinkConstant.CONNECTOR_IOTDB_USERNAME_KEY,
          PipeSinkConstant.SINK_IOTDB_USERNAME_KEY);
    }
  }

  private static void updatePipeUserIdFromUsername(
      final Map<String, String> attributes,
      final PipeParameters parameters,
      final String userIdAttributeKey,
      final String... usernameAttributeKeys) {
    final String username = parameters.getStringByKeys(usernameAttributeKeys);
    if (username != null) {
      final String userId = String.valueOf(AuthorityChecker.getUserId(username).orElse(-1L));
      new PipeParameters(attributes)
          .addOrReplaceEquivalentAttributes(new PipeParameters(Map.of(userIdAttributeKey, userId)));
    }
  }

  @Override
  public IConfigTask visitDropPipe(DropPipe node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new DropPipeTask(node);
  }

  @Override
  public IConfigTask visitStartPipe(StartPipe node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new StartPipeTask(node);
  }

  @Override
  public IConfigTask visitStopPipe(StopPipe node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new StopPipeTask(node);
  }

  @Override
  public IConfigTask visitShowPipes(ShowPipes node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowPipeTask(node, context.getSession().getUserName());
  }

  @Override
  public IConfigTask visitShowCreatePipe(ShowCreatePipe node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowCreatePipeTask(node.getPipeName(), context.getSession().getUserName());
  }

  @Override
  public IConfigTask visitShowCreateTopic(ShowCreateTopic node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowCreateTopicTask(node);
  }

  @Override
  public IConfigTask visitCreatePipePlugin(CreatePipePlugin node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    if (node.getUriString() == null || isUriTrusted(node.getUriString())) {
      // 1. user specified uri and that uri is trusted
      // 2. user doesn't specify uri
      return new CreatePipePluginTask(node);
    } else {
      // user specified uri and that uri is not trusted
      throw new SemanticException(getUnTrustedUriErrorMsg(node.getUriString()));
    }
  }

  @Override
  public IConfigTask visitDropPipePlugin(DropPipePlugin node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new DropPipePluginTask(node);
  }

  @Override
  public IConfigTask visitShowPipePlugins(ShowPipePlugins node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowPipePluginsTask(node);
  }

  @Override
  public IConfigTask visitShowCreatePipePlugin(ShowCreatePipePlugin node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowCreatePipePluginTask(Model.TABLE, node.getPluginName());
  }

  @Override
  public IConfigTask visitCreateTopic(CreateTopic node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);

    // Inject table model into the topic attributes
    node.getTopicAttributes()
        .put(SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    validateAndNormalizeColumnFilter(node.getTopicAttributes());
    validateAndNormalizeTagFilter(node.getTopicAttributes());

    return new CreateTopicTask(node);
  }

  @Override
  public IConfigTask visitAlterTopic(AlterTopic node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);

    node.getTopicAttributes()
        .put(SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    validateAndNormalizeColumnFilter(node.getTopicAttributes());
    validateAndNormalizeTagFilter(node.getTopicAttributes());

    return new AlterTopicTask(node);
  }

  private static void validateAndNormalizeColumnFilter(final Map<String, String> topicAttributes) {
    validateAndNormalizeSubscriptionFilter(
        topicAttributes, TopicConstant.COLUMN_FILTER_KEY, COLUMN_FILTER_PARSER::parseAndValidate);
  }

  private static void validateAndNormalizeTagFilter(final Map<String, String> topicAttributes) {
    validateAndNormalizeSubscriptionFilter(
        topicAttributes, TopicConstant.TAG_FILTER_KEY, TAG_FILTER_PARSER::parseAndValidate);
  }

  private static void validateAndNormalizeSubscriptionFilter(
      final Map<String, String> topicAttributes,
      final String expectedKey,
      final SubscriptionFilterValidator validator) {
    String filterKey = null;
    String filter = null;
    boolean hasFilter = false;
    for (final Map.Entry<String, String> entry : topicAttributes.entrySet()) {
      if (expectedKey.equalsIgnoreCase(entry.getKey())) {
        if (hasFilter) {
          throw new SemanticException(
              String.format(
                  DataNodeQueryMessages
                      .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_DUPLICATE_ARG_ATTRIBUTES_ARE_NOT_ALLOWED_27315578,
                  expectedKey));
        }
        hasFilter = true;
        filterKey = entry.getKey();
        filter = entry.getValue();
      }
    }

    if (!hasFilter) {
      return;
    }

    if (!expectedKey.equals(filterKey)) {
      topicAttributes.remove(filterKey);
      topicAttributes.put(expectedKey, filter);
    }

    try {
      validator.validate(filter);
    } catch (final SubscriptionException e) {
      throw new SemanticException(e.getMessage());
    }
  }

  @FunctionalInterface
  private interface SubscriptionFilterValidator {

    void validate(String filter) throws SubscriptionException;
  }

  @Override
  public IConfigTask visitDropTopic(DropTopic node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new DropTopicTask(node);
  }

  @Override
  public IConfigTask visitShowTopics(ShowTopics node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowTopicsTask(node);
  }

  @Override
  public IConfigTask visitShowSubscriptions(ShowSubscriptions node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowSubscriptionsTask(node);
  }

  @Override
  public IConfigTask visitDropSubscription(DropSubscription node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new DropSubscriptionTask(node);
  }

  @Override
  public IConfigTask visitShowCurrentUser(ShowCurrentUser node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowCurrentUserTask(context.getSession().getUserName());
  }

  @Override
  public IConfigTask visitShowCurrentSqlDialect(
      ShowCurrentSqlDialect node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowCurrentSqlDialectTask(context.getSession().getSqlDialect().name());
  }

  @Override
  public IConfigTask visitSetSqlDialect(SetSqlDialect node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    return new SetSqlDialectTask(node.getSqlDialect());
  }

  @Override
  public IConfigTask visitPrepare(Prepare node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    return new PrepareTask(node.getStatementName().getValue(), node.getSql());
  }

  @Override
  public IConfigTask visitDeallocate(Deallocate node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    return new DeallocateTask(node.getStatementName().getValue());
  }

  @Override
  public IConfigTask visitShowCurrentDatabase(ShowCurrentDatabase node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowCurrentDatabaseTask(context.getSession().getDatabaseName().orElse(null));
  }

  @Override
  public IConfigTask visitShowVersion(ShowVersion node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowVersionTask();
  }

  @Override
  public IConfigTask visitShowVariables(ShowVariables node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowVariablesTask();
  }

  @Override
  public IConfigTask visitShowClusterId(ShowClusterId node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowClusterIdTask();
  }

  @Override
  public IConfigTask visitShowCurrentTimestamp(ShowCurrentTimestamp node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowCurrentTimestampTask();
  }

  @Override
  public IConfigTask visitRelationalAuthorPlan(
      RelationalAuthorStatement node, MPPQueryContext context) {
    PasswordChangeAuditContext passwordAuditContext =
        PasswordChangeAuditContext.forTableStatement(node, context.getSession());
    UserRoleModificationAuditContext userRoleAuditContext =
        UserRoleModificationAuditContext.forTableStatement(
            node, context.getSession(), context.getSql());
    boolean executionDelegated = false;
    try {
      context.setQueryType(node.getQueryType());
      node.setExecutedByUserId(context.getUserId());
      TSStatus status = node.checkStatementIsValid(context.getSession().getUserName());
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new AccessDeniedException(status.getMessage());
      }
      accessControl.checkUserCanRunRelationalAuthorStatement(
          context.getSession().getUserName(), node, context);
      if (node.getAuthorType() == AuthorRType.UPDATE_USER) {
        visitUpdateUser(node);
      }
      IConfigTask task =
          PasswordChangeAuditTask.wrap(
              new RelationalAuthorizerTask(node, userRoleAuditContext), passwordAuditContext);
      executionDelegated = true;
      return task;
    } finally {
      if (!executionDelegated) {
        passwordAuditContext.log(null);
        userRoleAuditContext.log(null);
      }
    }
  }

  private void visitUpdateUser(RelationalAuthorStatement node) {
    final User user = AuthorityChecker.getAuthorityFetcher().getUser(node.getUserName(), true);
    node.setOldPassword(user.getPassword());
  }

  @Override
  public IConfigTask visitKillQuery(KillQuery node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    String allowedUsername = context.getSession().getUserName();
    if (accessControl.hasGlobalPrivilege(
        context.getSession().getUserEntity(), PrivilegeType.SYSTEM)) {
      allowedUsername = null;
    }
    return new KillQueryTask(node, allowedUsername);
  }

  @Override
  public IConfigTask visitCreateFunction(CreateFunction node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context, AuditLogOperation.DDL, node::getUdfName);
    if (node.getUriString().map(ExecutableManager::isUriTrusted).orElse(true)) {
      // 1. user specified uri and that uri is trusted
      // 2. user doesn't specify uri
      return new CreateFunctionTask(node);
    } else {
      // user specified uri and that uri is not trusted
      throw new SemanticException(getUnTrustedUriErrorMsg(node.getUriString().get()));
    }
  }

  @Override
  public IConfigTask visitShowFunctions(ShowFunctions node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowFunctionsTask(Model.TABLE);
  }

  @Override
  public IConfigTask visitShowCreateFunction(ShowCreateFunction node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowCreateFunctionTask(Model.TABLE, node.getFunctionName());
  }

  @Override
  public IConfigTask visitShowCreateTrigger(ShowCreateTrigger node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(
        context, AuditLogOperation.QUERY, node::getTriggerName);
    return new ShowCreateTriggerTask(node.getTriggerName());
  }

  @Override
  public IConfigTask visitShowCreateContinuousQuery(
      ShowCreateContinuousQuery node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context, AuditLogOperation.QUERY, node::getCqId);
    return new ShowCreateContinuousQueryTask(node.getCqId());
  }

  @Override
  public IConfigTask visitDropFunction(DropFunction node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context, AuditLogOperation.DDL, node::getUdfName);
    return new DropFunctionTask(Model.TABLE, node.getUdfName(), node.hasIfExistsCondition());
  }

  @Override
  public IConfigTask visitCreateExternalService(
      CreateExternalService node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new CreateExternalServiceTask(node);
  }

  @Override
  public IConfigTask visitStartExternalService(StartExternalService node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new StartExternalServiceTask(node.getServiceName());
  }

  @Override
  public IConfigTask visitStopExternalService(StopExternalService node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new StopExternalServiceTask(node.getServiceName());
  }

  @Override
  public IConfigTask visitDropExternalService(DropExternalService node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new DropExternalServiceTask(node.getServiceName(), node.isForcedly());
  }

  @Override
  public IConfigTask visitMigrateRegion(MigrateRegion migrateRegion, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    return new MigrateRegionTask(migrateRegion);
  }

  @Override
  public IConfigTask visitReconstructRegion(
      ReconstructRegion reconstructRegion, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    return new ReconstructRegionTask(reconstructRegion);
  }

  @Override
  public IConfigTask visitExtendRegion(ExtendRegion extendRegion, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    return new ExtendRegionTask(extendRegion);
  }

  @Override
  public IConfigTask visitRemoveRegion(RemoveRegion removeRegion, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    // As the implementation is identical, we'll simply translate to the
    // corresponding tree-model variant and execute that.
    return new RemoveRegionTask(removeRegion);
  }

  @Override
  public IConfigTask visitCreateTraining(CreateTraining node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new CreateTuningTask(
        node.getModelId(), node.getParameters(), node.getExistingModelId(), node.getTargetSql());
  }

  @Override
  public IConfigTask visitCreateModel(CreateModel node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    String uri = node.getUri();
    if (uri != null && ExecutableManager.isUriTrusted(uri)) {
      // user specified uri and that uri is trusted
      return new CreateModelTask(node.getModelId(), uri);
    }
    // user specified uri and that uri is not trusted
    throw new SemanticException(getUnTrustedUriErrorMsg(uri));
  }

  @Override
  public IConfigTask visitShowModels(ShowModels node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowModelsTask(node.getModelId());
  }

  @Override
  public IConfigTask visitDropModel(DropModel node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new DropModelTask(node.getModelId());
  }

  @Override
  public IConfigTask visitShowLoadedModels(ShowLoadedModels node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new ShowLoadedModelsTask(node.getDeviceIdList());
  }

  @Override
  public IConfigTask visitShowAIDevices(ShowAIDevices node, MPPQueryContext context) {
    context.setQueryType(QueryType.READ);
    return new ShowAIDevicesTask();
  }

  @Override
  public IConfigTask visitLoadModel(LoadModel node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new LoadModelTask(node.getModelId(), node.getDeviceIdList());
  }

  @Override
  public IConfigTask visitUnloadModel(UnloadModel node, MPPQueryContext context) {
    context.setQueryType(QueryType.OTHER);
    accessControl.checkUserGlobalSysPrivilege(context);
    return new UnloadModelTask(node.getModelId(), node.getDeviceIdList());
  }
}
