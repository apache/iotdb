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

package org.apache.iotdb.confignode.persistence.schema;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.node.role.IDatabaseMNode;
import org.apache.iotdb.commons.schema.table.TableNodeStatus;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.persistence.schema.mnode.IConfigMNode;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.db.utils.SchemaUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Pair;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.iotdb.commons.schema.SchemaConstant.ALL_MATCH_SCOPE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ConfigMTreeTest {

  private ConfigMTree root;
  private static final String SCHEMA_FILE = "oldsnapshot/cluster_schema.bin";
  private static final String TABLE_SCHEMA_FILE = "oldsnapshot/table_cluster_schema.bin";

  @Before
  public void setUp() throws Exception {
    root = new ConfigMTree(false);
  }

  @After
  public void tearDown() throws Exception {
    root.clear();
  }

  @Test
  @SuppressWarnings("squid:S5783")
  public void testSetStorageGroupExceptionMessage() {
    try {
      root.setDatabase(new PartialPath("root.edge1.access"));
      root.setDatabase(new PartialPath("root.edge1"));
      fail("Expected exception");
    } catch (final MetadataException e) {
      assertEquals(
          "some children of root.edge1 have already been created as database", e.getMessage());
    }
    try {
      root.setDatabase(new PartialPath("root.edge2"));
      root.setDatabase(new PartialPath("root.edge2.access"));
      fail("Expected exception");
    } catch (final MetadataException e) {
      assertEquals("root.edge2 has already been created as database", e.getMessage());
    }
    try {
      root.setDatabase(new PartialPath("root.edge1.access"));
      fail("Expected exception");
    } catch (final MetadataException e) {
      assertEquals("root.edge1.access has already been created as database", e.getMessage());
    }
  }

  @Test
  public void testAddAndPathExist() throws MetadataException {
    final String path1 = "root";
    root.setDatabase(new PartialPath("root.laptop"));
    assertTrue(root.isDatabaseAlreadySet(new PartialPath(path1)));
    assertTrue(root.isDatabaseAlreadySet(new PartialPath("root.laptop")));
    assertTrue(root.isDatabaseAlreadySet(new PartialPath("root.laptop.d1")));
  }

  @Test
  public void testSetStorageGroup() throws IllegalPathException {
    try {
      root.setDatabase(new PartialPath("root.laptop.d1"));
      assertTrue(root.isDatabaseAlreadySet(new PartialPath("root.laptop.d1")));
      assertTrue(root.isDatabaseAlreadySet(new PartialPath("root.laptop.d1.s1")));
    } catch (final MetadataException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
    try {
      root.setDatabase(new PartialPath("root.laptop.d2"));
    } catch (final MetadataException e) {
      fail(e.getMessage());
    }
    try {
      root.setDatabase(new PartialPath("root.laptop"));
    } catch (final MetadataException e) {
      Assert.assertEquals(
          "some children of root.laptop have already been created as database", e.getMessage());
    }

    try {
      root.deleteDatabase(new PartialPath("root.laptop.d1"));
    } catch (final MetadataException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
    assertFalse(root.isDatabaseAlreadySet(new PartialPath("root.laptop.d1")));
    assertTrue(root.isDatabaseAlreadySet(new PartialPath("root.laptop")));
    assertTrue(root.isDatabaseAlreadySet(new PartialPath("root.laptop.d2")));
  }

  @Test
  public void testGetAllFileNamesByPath() {
    try {
      root.setDatabase(new PartialPath("root.laptop.d1"));
      root.setDatabase(new PartialPath("root.laptop.d2"));

      final List<PartialPath> list = new ArrayList<>();

      list.add(new PartialPath("root.laptop.d1"));
      assertEquals(list, root.getBelongedDatabases(new PartialPath("root.laptop.d1.s1")));
      assertEquals(list, root.getBelongedDatabases(new PartialPath("root.laptop.d1")));

      list.add(new PartialPath("root.laptop.d2"));
      assertEquals(list, root.getBelongedDatabases(new PartialPath("root.laptop.**")));
      assertEquals(list, root.getBelongedDatabases(new PartialPath("root.**")));
    } catch (final MetadataException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void testCheckStorageExistOfPath() {
    try {
      assertTrue(root.getBelongedDatabases(new PartialPath("root")).isEmpty());
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle")).isEmpty());
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle.device0")).isEmpty());
      assertTrue(
          root.getBelongedDatabases(new PartialPath("root.vehicle.device0.sensor")).isEmpty());

      root.setDatabase(new PartialPath("root.vehicle"));
      assertFalse(root.getBelongedDatabases(new PartialPath("root.vehicle")).isEmpty());
      assertFalse(root.getBelongedDatabases(new PartialPath("root.vehicle.device0")).isEmpty());
      assertFalse(
          root.getBelongedDatabases(new PartialPath("root.vehicle.device0.sensor")).isEmpty());
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle1")).isEmpty());
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle1.device0")).isEmpty());

      root.setDatabase(new PartialPath("root.vehicle1.device0"));
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle1.device1")).isEmpty());
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle1.device2")).isEmpty());
      assertTrue(root.getBelongedDatabases(new PartialPath("root.vehicle1.device3")).isEmpty());
      assertFalse(root.getBelongedDatabases(new PartialPath("root.vehicle1.device0")).isEmpty());
    } catch (final MetadataException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void testIllegalStorageGroup() {
    try {
      root.setDatabase(new PartialPath("root.\"sg.ln\""));
    } catch (final MetadataException e) {
      Assert.assertEquals("root.\"sg.ln\" is not a legal path", e.getMessage());
    }
  }

  @Test
  public void testCountStorageGroup() throws MetadataException {
    root.setDatabase(new PartialPath("root.sg1"));
    root.setDatabase(new PartialPath("root.a.sg1"));
    root.setDatabase(new PartialPath("root.a.b.sg1"));
    root.setDatabase(new PartialPath("root.sg2"));
    root.setDatabase(new PartialPath("root.a.sg2"));
    root.setDatabase(new PartialPath("root.sg3"));
    root.setDatabase(new PartialPath("root.a.b.sg3"));

    assertEquals(7, root.getDatabaseNum(new PartialPath("root.**"), ALL_MATCH_SCOPE, false, false));
    assertEquals(3, root.getDatabaseNum(new PartialPath("root.*"), ALL_MATCH_SCOPE, false, false));
    assertEquals(
        2, root.getDatabaseNum(new PartialPath("root.*.*"), ALL_MATCH_SCOPE, false, false));
    assertEquals(
        2, root.getDatabaseNum(new PartialPath("root.*.*.*"), ALL_MATCH_SCOPE, false, false));
    assertEquals(
        1, root.getDatabaseNum(new PartialPath("root.*.sg1"), ALL_MATCH_SCOPE, false, false));
    assertEquals(
        2, root.getDatabaseNum(new PartialPath("root.**.sg1"), ALL_MATCH_SCOPE, false, false));
    assertEquals(
        1, root.getDatabaseNum(new PartialPath("root.sg3"), ALL_MATCH_SCOPE, false, false));
    assertEquals(
        2, root.getDatabaseNum(new PartialPath("root.*.b.*"), ALL_MATCH_SCOPE, false, false));
  }

  @Test
  public void testGetNodeListInLevel() throws MetadataException {
    root.setDatabase(new PartialPath("root.sg1"));

    root.setDatabase(new PartialPath("root.sg2"));

    Pair<List<PartialPath>, Set<PartialPath>> result =
        root.getNodesListInGivenLevel(new PartialPath("root.**"), 3, false, ALL_MATCH_SCOPE);
    Assert.assertEquals(0, result.left.size());
    Assert.assertEquals(2, result.right.size());

    result = root.getNodesListInGivenLevel(new PartialPath("root.**"), 1, false, ALL_MATCH_SCOPE);
    Assert.assertEquals(2, result.left.size());
    Assert.assertEquals(2, result.right.size());

    result = root.getNodesListInGivenLevel(new PartialPath("root.*.*"), 2, false, ALL_MATCH_SCOPE);
    Assert.assertEquals(0, result.left.size());
    Assert.assertEquals(2, result.right.size());

    result = root.getNodesListInGivenLevel(new PartialPath("root.*.*"), 1, false, ALL_MATCH_SCOPE);
    Assert.assertEquals(0, result.left.size());
    Assert.assertEquals(2, result.right.size());

    root.setDatabase(new PartialPath("root.test.`001.002.003`"));
    root.setDatabase(new PartialPath("root.test.g_0.s_0_b001"));
    root.setDatabase(new PartialPath("root.sg"));
    root.setDatabase(new PartialPath("root.ln"));

    result =
        root.getNodesListInGivenLevel(new PartialPath("root.*.*.s1"), 2, true, ALL_MATCH_SCOPE);
    Assert.assertEquals(0, result.left.size());
    Assert.assertEquals(5, result.right.size());
    Assert.assertTrue(result.right.contains(new PartialPath("root.sg1")));
    Assert.assertTrue(result.right.contains(new PartialPath("root.sg2")));
    Assert.assertTrue(result.right.contains(new PartialPath("root.sg")));
    Assert.assertTrue(result.right.contains(new PartialPath("root.ln")));
    Assert.assertTrue(result.right.contains(new PartialPath("root.test.`001.002.003`")));
  }

  @Test
  public void testSerialization() throws Exception {
    final PartialPath[] pathList =
        new PartialPath[] {
          new PartialPath("root.`root`"),
          new PartialPath("root.a.sg"),
          new PartialPath("root.a.b.sg"),
          new PartialPath("root.a.a.b.sg")
        };
    for (int i = 0; i < pathList.length; i++) {
      root.setDatabase(pathList[i]);
      final IDatabaseMNode<IConfigMNode> databaseMNode =
          root.getDatabaseNodeByDatabasePath(pathList[i]);
      databaseMNode.getAsMNode().getDatabaseSchema().setDataReplicationFactor(i);
      databaseMNode.getAsMNode().getDatabaseSchema().setSchemaReplicationFactor(i);
      databaseMNode.getAsMNode().getDatabaseSchema().setTimePartitionInterval(i);
      root.getNodeWithAutoCreate(pathList[i].concatNode("a")).setSchemaTemplateId(i);
    }

    final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    root.serialize(outputStream);

    final ConfigMTree newTree = new ConfigMTree(false);
    final ByteArrayInputStream inputStream = new ByteArrayInputStream(outputStream.toByteArray());
    newTree.deserialize(inputStream, new ConfigSchemaStatistics());

    for (int i = 0; i < pathList.length; i++) {
      final TDatabaseSchema databaseSchema =
          newTree.getDatabaseNodeByDatabasePath(pathList[i]).getAsMNode().getDatabaseSchema();
      Assert.assertEquals(i, databaseSchema.getSchemaReplicationFactor());
      Assert.assertEquals(i, databaseSchema.getDataReplicationFactor());
      Assert.assertEquals(i, databaseSchema.getTimePartitionInterval());
      assertEquals(
          i, newTree.getNodeWithAutoCreate(pathList[i].concatNode("a")).getSchemaTemplateId());
    }

    assertEquals(
        3,
        newTree.getMatchedDatabases(new PartialPath("root.**.sg"), ALL_MATCH_SCOPE, false).size());
    assertEquals(
        2,
        newTree
            .getMatchedDatabases(new PartialPath("root.**.b.sg"), ALL_MATCH_SCOPE, false)
            .size());
    assertEquals(
        1,
        newTree.getMatchedDatabases(new PartialPath("root.*.*.sg"), ALL_MATCH_SCOPE, false).size());
    assertEquals(
        3, newTree.getMatchedDatabases(new PartialPath("root.a"), ALL_MATCH_SCOPE, true).size());
    assertEquals(
        1, newTree.getMatchedDatabases(new PartialPath("root.a.b"), ALL_MATCH_SCOPE, true).size());
    assertEquals(
        1,
        newTree.getMatchedDatabases(new PartialPath("root.a.b.sg"), ALL_MATCH_SCOPE, true).size());
  }

  @Test
  public void testTableSerialization() throws Exception {
    root = new ConfigMTree(true);

    final PartialPath[] pathList =
        new PartialPath[] {
          new PartialPath("root.sg"),
          new PartialPath("root.a.sg"),
          new PartialPath("root.a.b.sg"),
          new PartialPath("root.a.a.b.sg")
        };

    for (int i = 0; i < pathList.length; i++) {
      root.setDatabase(pathList[i]);
      final IDatabaseMNode<IConfigMNode> databaseMNode =
          root.getDatabaseNodeByDatabasePath(pathList[i]);
      databaseMNode
          .getAsMNode()
          .getDatabaseSchema()
          .setName(
              PathUtils.unQualifyDatabaseName(
                  databaseMNode.getAsMNode().getDatabaseSchema().getName()));
      databaseMNode.getAsMNode().getDatabaseSchema().setDataReplicationFactor(i);
      databaseMNode.getAsMNode().getDatabaseSchema().setSchemaReplicationFactor(i);
      databaseMNode.getAsMNode().getDatabaseSchema().setTimePartitionInterval(i);
      databaseMNode.getAsMNode().getDatabaseSchema().setIsTableModel(true);

      final String tableName = "table" + i;
      final TsTable table = new TsTable(tableName);
      table.addColumnSchema(new TagColumnSchema("Id", TSDataType.STRING));
      table.addColumnSchema(new AttributeColumnSchema("Attr", TSDataType.STRING));
      table.addColumnSchema(
          new FieldColumnSchema(
              "Measurement", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.SNAPPY));

      root.preCreateTable(pathList[i], table);
      root.commitCreateTable(pathList[i], tableName);
    }

    final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    root.serialize(outputStream);

    final ConfigMTree newTree = new ConfigMTree(true);
    final ByteArrayInputStream inputStream = new ByteArrayInputStream(outputStream.toByteArray());
    newTree.deserialize(inputStream, new ConfigSchemaStatistics());

    for (int i = 0; i < pathList.length; i++) {
      final TDatabaseSchema databaseSchema =
          newTree.getDatabaseNodeByDatabasePath(pathList[i]).getAsMNode().getDatabaseSchema();
      Assert.assertEquals(i, databaseSchema.getSchemaReplicationFactor());
      Assert.assertEquals(i, databaseSchema.getDataReplicationFactor());
      Assert.assertEquals(i, databaseSchema.getTimePartitionInterval());
    }

    assertEquals(
        3,
        newTree.getMatchedDatabases(new PartialPath("root.**.sg"), ALL_MATCH_SCOPE, false).size());
    assertEquals(
        2,
        newTree
            .getMatchedDatabases(new PartialPath("root.**.b.sg"), ALL_MATCH_SCOPE, false)
            .size());
    assertEquals(
        1,
        newTree.getMatchedDatabases(new PartialPath("root.*.*.sg"), ALL_MATCH_SCOPE, false).size());
    assertEquals(
        3, newTree.getMatchedDatabases(new PartialPath("root.a"), ALL_MATCH_SCOPE, true).size());
    assertEquals(
        1, newTree.getMatchedDatabases(new PartialPath("root.a.b"), ALL_MATCH_SCOPE, true).size());
    assertEquals(
        1,
        newTree.getMatchedDatabases(new PartialPath("root.a.b.sg"), ALL_MATCH_SCOPE, true).size());

    for (int i = 0; i < pathList.length; i++) {
      final List<TsTable> tables = newTree.getAllUsingTablesUnderSpecificDatabase(pathList[i]);
      assertEquals(1, tables.size());
      final TsTable table = tables.get(0);
      assertEquals("table" + i, table.getTableName());
      assertEquals(1, table.getTagNum());
      // currently, only construct the TsTable would not carry the time column
      assertEquals(3, table.getColumnNum());
    }
  }

  @Test
  public void testPreCreateTableRejectsEmptyName() throws Exception {
    final PartialPath database = new PartialPath("root.sg");
    root.setDatabase(database);

    final MetadataException exception =
        Assert.assertThrows(
            MetadataException.class, () -> root.preCreateTable(database, new TsTable("")));

    assertEquals(
        ConfigNodeMessages.EXCEPTION_TABLE_NAME_MUST_NOT_BE_EMPTY_89B81B31, exception.getMessage());
    Assert.assertNull(root.getDatabaseNodeByDatabasePath(database).getAsMNode().getChild(""));
  }

  @Test
  public void testPreCreateTableAcceptsNonEmptyDelimitedNames() throws Exception {
    final PartialPath database = new PartialPath("root.sg");
    root.setDatabase(database);

    for (final String tableName : new String[] {"bad.name", "bad/name"}) {
      root.preCreateTable(database, new TsTable(tableName));
      Assert.assertNotNull(
          root.getDatabaseNodeByDatabasePath(database).getAsMNode().getChild(tableName));
    }
  }

  @Test
  public void testPreCreateTableViewRejectsEmptyName() throws Exception {
    final PartialPath database = new PartialPath("root.sg");
    root.setDatabase(database);

    final MetadataException exception =
        Assert.assertThrows(
            MetadataException.class,
            () -> root.preCreateTableView(database, new TsTable(""), TableNodeStatus.PRE_CREATE));

    assertEquals(
        ConfigNodeMessages.EXCEPTION_TABLE_NAME_MUST_NOT_BE_EMPTY_89B81B31, exception.getMessage());
    Assert.assertNull(root.getDatabaseNodeByDatabasePath(database).getAsMNode().getChild(""));
  }

  @Test
  public void testAlterColumnTypeUpdatesCompatibleEncoding() throws Exception {
    root = new ConfigMTree(true);

    final PartialPath database = new PartialPath("root.sg");
    root.setDatabase(database);
    final IDatabaseMNode<IConfigMNode> databaseNode = root.getDatabaseNodeByDatabasePath(database);
    databaseNode
        .getAsMNode()
        .getDatabaseSchema()
        .setName(PathUtils.unQualifyDatabaseName(database.getFullPath()));
    databaseNode.getAsMNode().getDatabaseSchema().setIsTableModel(true);

    final TsTable table = new TsTable("table1");
    table.addColumnSchema(new TagColumnSchema("id", TSDataType.STRING));
    table.addColumnSchema(
        new FieldColumnSchema(
            "measurement", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.SNAPPY));
    root.preCreateTable(database, table);
    root.commitCreateTable(database, table.getTableName());

    root.preAlterColumnDataType(database, table.getTableName(), "measurement", TSDataType.STRING);

    final TSEncoding expectedEncoding =
        SchemaUtils.getDataTypeCompatibleEncoding(TSDataType.STRING, TSEncoding.GORILLA);
    Assert.assertNotEquals(TSEncoding.GORILLA, expectedEncoding);

    final TsTable preAlteredTable = root.getUsingTableSchema(database, table.getTableName());
    final FieldColumnSchema preAlteredField =
        (FieldColumnSchema) preAlteredTable.getColumnSchema("measurement");
    Assert.assertEquals(TSDataType.STRING, preAlteredField.getDataType());
    Assert.assertEquals(expectedEncoding, preAlteredField.getEncoding());

    root.commitAlterColumnDataType(
        database, table.getTableName(), "measurement", TSDataType.STRING);

    final TsTable committedTable = root.getUsingTableSchema(database, table.getTableName());
    final FieldColumnSchema committedField =
        (FieldColumnSchema) committedTable.getColumnSchema("measurement");
    Assert.assertEquals(TSDataType.STRING, committedField.getDataType());
    Assert.assertEquals(expectedEncoding, committedField.getEncoding());

    Assert.assertTrue(
        root.getTableSchemaDetails(database, table.getTableName()).preAlteredColumns.isEmpty());
  }

  @Test
  public void testDescKeepsPreDeletedColumns() throws Exception {
    root = new ConfigMTree(true);

    final PartialPath database = new PartialPath("root.sg");
    root.setDatabase(database);
    final IDatabaseMNode<IConfigMNode> databaseNode = root.getDatabaseNodeByDatabasePath(database);
    databaseNode
        .getAsMNode()
        .getDatabaseSchema()
        .setName(PathUtils.unQualifyDatabaseName(database.getFullPath()));
    databaseNode.getAsMNode().getDatabaseSchema().setIsTableModel(true);

    final TsTable table = new TsTable("table1");
    table.addColumnSchema(new TagColumnSchema("id", TSDataType.STRING));
    table.addColumnSchema(
        new FieldColumnSchema(
            "measurement", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.SNAPPY));
    root.preCreateTable(database, table);
    root.commitCreateTable(database, table.getTableName());

    root.preDeleteColumn(database, table.getTableName(), "measurement", false);

    // DESC keeps a column whose deletion is still pending, so that the user can see it.
    Assert.assertNotNull(
        root.getTableSchemaForDesc(database, table.getTableName()).getColumnSchema("measurement"));
    // A DataNode must not see that column any more.
    Assert.assertNull(
        root.getUsingTableSchema(database, table.getTableName()).getColumnSchema("measurement"));
  }

  @Test
  public void testDropColumnClearsPendingDataTypeChange() throws Exception {
    root = new ConfigMTree(true);

    final PartialPath database = new PartialPath("root.sg");
    root.setDatabase(database);
    final IDatabaseMNode<IConfigMNode> databaseNode = root.getDatabaseNodeByDatabasePath(database);
    databaseNode
        .getAsMNode()
        .getDatabaseSchema()
        .setName(PathUtils.unQualifyDatabaseName(database.getFullPath()));
    databaseNode.getAsMNode().getDatabaseSchema().setIsTableModel(true);

    final TsTable table = new TsTable("table1");
    table.addColumnSchema(new TagColumnSchema("id", TSDataType.STRING));
    table.addColumnSchema(
        new FieldColumnSchema(
            "measurement", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.SNAPPY));
    root.preCreateTable(database, table);
    root.commitCreateTable(database, table.getTableName());

    root.preAlterColumnDataType(database, table.getTableName(), "measurement", TSDataType.STRING);
    Assert.assertTrue(
        root.getTableSchemaDetails(database, table.getTableName())
            .preAlteredColumns
            .containsKey("measurement"));

    root.preDeleteColumn(database, table.getTableName(), "measurement", false);

    ConfigMTree.TableSchemaDetails tableSchemaDetails =
        root.getTableSchemaDetails(database, table.getTableName());
    Assert.assertTrue(tableSchemaDetails.preDeletedColumns.contains("measurement"));
    // The pending data type change is moot once the column is dropped.
    Assert.assertFalse(tableSchemaDetails.preAlteredColumns.containsKey("measurement"));
  }

  @Test
  public void testSetTemplate() throws MetadataException {
    root.setDatabase(new PartialPath("root.a"));
    PartialPath path = new PartialPath("root.a.template0");
    try {
      root.checkTemplateOnPath(path);
    } catch (MetadataException e) {
      fail();
    }

    IConfigMNode node = root.getNodeWithAutoCreate(path);
    node.setSchemaTemplateId(0);

    try {
      root.checkTemplateOnPath(path);
      fail();
    } catch (MetadataException ignore) {
    }

    path = new PartialPath("root.a.b.template0");
    node = root.getNodeWithAutoCreate(path);
    node.setSchemaTemplateId(0);

    try {
      root.checkTemplateOnPath(path);
      fail();
    } catch (MetadataException ignore) {
    }

    try {
      List<String> pathList = root.getPathsSetOnTemplate(0, ALL_MATCH_SCOPE, false);
      Assert.assertTrue(pathList.contains("root.a.template0"));
      Assert.assertTrue(pathList.contains("root.a.b.template0"));
    } catch (MetadataException e) {
      fail();
    }
  }

  @Test
  public void deserializeSchemaFromSnapshot() {
    String pathStr = this.getClass().getClassLoader().getResource(SCHEMA_FILE).getFile();
    File schemaFile = new File(pathStr);
    try (InputStream inputStream = Files.newInputStream(schemaFile.getAbsoluteFile().toPath())) {
      ConfigMTree treeMTree = new ConfigMTree(false);
      treeMTree.deserialize(inputStream, new ConfigSchemaStatistics());

      Set<String> databaseSet = new HashSet<>();
      for (PartialPath path : treeMTree.getAllDatabasePaths(false)) {
        databaseSet.add(path.getFullPath());
      }
      Assert.assertTrue(databaseSet.contains("root.__audit"));
    } catch (IOException | MetadataException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void deserializeTableSchemaFromSnapshot() {
    String pathStr = this.getClass().getClassLoader().getResource(TABLE_SCHEMA_FILE).getFile();
    File schemaFile = new File(pathStr);
    try (InputStream inputStream = Files.newInputStream(schemaFile.getAbsoluteFile().toPath())) {
      ConfigMTree tableMTree = new ConfigMTree(true);
      tableMTree.deserialize(inputStream, new ConfigSchemaStatistics());

      Set<String> databaseSet = new HashSet<>();
      for (PartialPath path : tableMTree.getAllDatabasePaths(true)) {
        databaseSet.add(path.getTailNode());
      }
      Assert.assertTrue(databaseSet.contains("test_g_0"));

      Set<String> tableSet = new HashSet<>();
      for (Map.Entry<String, List<Pair<TsTable, TableNodeStatus>>> entry :
          tableMTree.getAllTables().entrySet()) {
        List<Pair<TsTable, TableNodeStatus>> tablePairs = entry.getValue();
        for (Pair<TsTable, TableNodeStatus> pair : tablePairs) {
          TsTable tsTable = pair.getLeft();
          if (tsTable != null) {
            tableSet.add(tsTable.getTableName());
          }
        }
      }
      Assert.assertTrue(tableSet.contains("table_0"));
    } catch (IOException | MetadataException e) {
      throw new RuntimeException(e);
    }
  }
}
