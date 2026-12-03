/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.it;

import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.jdbc.Config;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies that a LOADed TsFile is served consistently by every DataNode.
 *
 * <p>The test LOADs one TsFile through a single DataNode, so LOAD is the only statement that
 * creates the database, its schema, and its DataRegions. It then connects to each DataNode in turn
 * and queries the loaded data directly on that node, which makes the node answer from its own
 * replicas first. All nodes must return the same rows, both while the data is still in the
 * memtables and after each node has flushed it to TsFiles.
 */
@RunWith(IoTDBTestRunner.class)
@Category({ClusterIT.class})
public class IoTDBLoadLocalQueryConsistencyIT {

  private static final int CONFIG_NODE_NUM = 3;
  private static final int DATA_NODE_NUM = 3;
  private static final int REPLICATION_FACTOR = 3;

  private static final String DATABASE = "root.load_local_query";
  private static final List<String> DEVICES =
      Arrays.asList(DATABASE + ".d0", DATABASE + ".d1", DATABASE + ".d2");
  private static final List<String> MEASUREMENTS = Arrays.asList("s1", "s2", "s3");
  private static final int POINT_COUNT_PER_DEVICE = 1_000;

  /** Upper bound for a DataNode to apply the LOAD and answer the local query. */
  private static final long QUERY_TIMEOUT_SECONDS = 120;

  private File tmpDir;

  @BeforeClass
  public static void setUpClass() {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setDataRegionConsensusProtocolClass(ConsensusFactory.IOT_CONSENSUS)
        .setSchemaReplicationFactor(REPLICATION_FACTOR)
        .setDataReplicationFactor(REPLICATION_FACTOR)
        .setDefaultDataRegionGroupNumPerDatabase(1)
        .setDataRegionPerDataNode(1);
    EnvFactory.getEnv().initClusterEnvironment(CONFIG_NODE_NUM, DATA_NODE_NUM);
  }

  @AfterClass
  public static void tearDownClass() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Before
  public void setUp() throws Exception {
    tmpDir = new File(Files.createTempDirectory("load-local-query-it").toUri());
  }

  @After
  public void tearDown() throws Exception {
    // Cleanup only: the cluster is removed by tearDownClass, so a failure here must not hide the
    // result of the test itself.
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("delete database " + DATABASE);
    } catch (final SQLException ignored) {
      // Nothing to clean up when LOAD never created the database.
    }

    final File[] files = tmpDir.listFiles();
    if (files != null) {
      for (final File file : files) {
        deleteRecursively(file);
      }
    }
    Assert.assertTrue(tmpDir.delete());
  }

  @Test
  public void testLoadThenQueriesOnEveryDataNodeAreConsistent() throws Exception {
    generateTsFile(new File(tmpDir, "load-local-query.tsfile"));
    final List<String> expectedRows = expectedRows();

    // LOAD only through DataNode 0: both the database and the schema are created by LOAD.
    try (final Connection connection = connectToDataNode(0);
        final Statement statement = connection.createStatement()) {
      statement.execute("load \"" + tmpDir.getAbsolutePath() + "\"");
    }

    // Each DataNode must host a replica of the LOAD-created DataRegions; only then is a query sent
    // to that node answered from its own local data.
    assertEveryDataNodeHostsALoadedReplica();

    // Every DataNode answers from its own replicas, so the rows must already agree while the LOADed
    // tablets are still in the memtables.
    final Map<Integer, List<String>> rowsBeforeFlush = queryEveryDataNode(expectedRows);
    assertAllDataNodesAgree(rowsBeforeFlush);

    flushEveryDataNode();

    // The same queries must keep returning the very same rows once the data has been flushed.
    final Map<Integer, List<String>> rowsAfterFlush = queryEveryDataNode(expectedRows);
    assertAllDataNodesAgree(rowsAfterFlush);
    Assert.assertEquals(rowsBeforeFlush, rowsAfterFlush);
  }

  /**
   * Queries the loaded data through every DataNode and returns the rows each node answered with.
   *
   * <p>Each iteration waits until the node has applied the LOAD, because a replica that lags behind
   * legitimately answers with fewer rows for a short while.
   */
  private static Map<Integer, List<String>> queryEveryDataNode(final List<String> expectedRows) {
    final Map<Integer, List<String>> rowsByDataNode = new LinkedHashMap<>();
    for (int dataNodeIndex = 0; dataNodeIndex < DATA_NODE_NUM; dataNodeIndex++) {
      final int dataNode = dataNodeIndex;
      final AtomicReference<List<String>> lastRows = new AtomicReference<>();
      Awaitility.await()
          .atMost(QUERY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .ignoreExceptions()
          .untilAsserted(
              () -> {
                try (final Connection connection = connectToDataNode(dataNode)) {
                  final List<String> rows = queryRows(connection);
                  Assert.assertEquals(
                      "DataNode " + dataNode + " does not return the LOADed rows",
                      expectedRows,
                      rows);
                  lastRows.set(rows);
                }
              });
      rowsByDataNode.put(dataNode, lastRows.get());
    }
    return rowsByDataNode;
  }

  private static void assertAllDataNodesAgree(final Map<Integer, List<String>> rowsByDataNode) {
    final List<String> referenceRows = rowsByDataNode.get(0);
    for (final Map.Entry<Integer, List<String>> entry : rowsByDataNode.entrySet()) {
      Assert.assertEquals(
          "DataNode " + entry.getKey() + " disagrees with DataNode 0",
          referenceRows,
          entry.getValue());
    }
  }

  /**
   * Asserts that LOAD created at least one DataRegion and that every DataNode holds a replica of
   * each of them, so the queries issued below are answered from local data.
   */
  private static void assertEveryDataNodeHostsALoadedReplica() {
    Awaitility.await()
        .atMost(QUERY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        .pollInterval(1, TimeUnit.SECONDS)
        .ignoreExceptions()
        .untilAsserted(
            () -> {
              final Map<Integer, Set<Integer>> replicasByRegion = loadRegionReplicas();
              Assert.assertFalse(
                  "LOAD must create at least one DataRegion", replicasByRegion.isEmpty());
              for (final Map.Entry<Integer, Set<Integer>> entry : replicasByRegion.entrySet()) {
                Assert.assertEquals(
                    "DataRegion " + entry.getKey() + " must be replicated on every DataNode",
                    DATA_NODE_NUM,
                    entry.getValue().size());
              }
            });
  }

  /** The DataRegions of the LOADed database, mapped to the DataNodes that hold a replica. */
  private static Map<Integer, Set<Integer>> loadRegionReplicas() throws SQLException {
    final Map<Integer, Set<Integer>> replicasByRegion = new HashMap<>();
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("show regions")) {
      while (resultSet.next()) {
        if (!"DataRegion".equals(resultSet.getString(ColumnHeaderConstant.TYPE))
            || !DATABASE.equals(resultSet.getString(ColumnHeaderConstant.DATABASE))) {
          continue;
        }
        replicasByRegion
            .computeIfAbsent(
                resultSet.getInt(ColumnHeaderConstant.REGION_ID), id -> new HashSet<>())
            .add(resultSet.getInt(ColumnHeaderConstant.DATA_NODE_ID));
      }
    }
    return replicasByRegion;
  }

  /** Runs the flush on every DataNode, so the next queries read the data back from TsFiles. */
  private static void flushEveryDataNode() throws SQLException {
    for (int dataNodeIndex = 0; dataNodeIndex < DATA_NODE_NUM; dataNodeIndex++) {
      try (final Connection connection = connectToDataNode(dataNodeIndex);
          final Statement statement = connection.createStatement()) {
        statement.execute("flush");
      }
    }
  }

  private static List<String> queryRows(final Connection connection) throws SQLException {
    final List<String> rows = new ArrayList<>();
    try (final Statement statement = connection.createStatement()) {
      for (final String device : DEVICES) {
        try (final ResultSet resultSet =
            statement.executeQuery(
                "select "
                    + String.join(",", MEASUREMENTS)
                    + " from "
                    + device
                    + " order by time")) {
          while (resultSet.next()) {
            rows.add(
                device
                    + "|"
                    + resultSet.getLong(1)
                    + "|"
                    + resultSet.getLong(2)
                    + "|"
                    + resultSet.getDouble(3)
                    + "|"
                    + resultSet.getString(4));
          }
        }
      }
    }
    return rows;
  }

  private static List<String> expectedRows() {
    final List<String> rows = new ArrayList<>(DEVICES.size() * POINT_COUNT_PER_DEVICE);
    for (final String device : DEVICES) {
      for (int pointIndex = 0; pointIndex < POINT_COUNT_PER_DEVICE; pointIndex++) {
        rows.add(
            device
                + "|"
                + (pointIndex + 1L)
                + "|"
                + pointIndex
                + "|"
                + (pointIndex * 1.5d)
                + "|value"
                + pointIndex);
      }
    }
    return rows;
  }

  private static void generateTsFile(final File file) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN),
            new MeasurementSchema("s2", TSDataType.DOUBLE, TSEncoding.PLAIN),
            new MeasurementSchema("s3", TSDataType.TEXT, TSEncoding.PLAIN));
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      for (final String device : DEVICES) {
        writer.registerTimeseries(new Path(device), schemas);
        final Tablet tablet = new Tablet(device, schemas, POINT_COUNT_PER_DEVICE);
        for (int pointIndex = 0; pointIndex < POINT_COUNT_PER_DEVICE; pointIndex++) {
          tablet.addTimestamp(pointIndex, pointIndex + 1L);
          tablet.addValue(pointIndex, 0, (long) pointIndex);
          tablet.addValue(pointIndex, 1, pointIndex * 1.5d);
          tablet.addValue(pointIndex, 2, "value" + pointIndex);
        }
        writer.writeTree(tablet);
      }
    }
  }

  /** Connects directly to one DataNode, so the query is coordinated by that node. */
  private static Connection connectToDataNode(final int dataNodeIndex) throws SQLException {
    return DriverManager.getConnection(
        Config.IOTDB_URL_PREFIX
            + EnvFactory.getEnv().getDataNodeWrapper(dataNodeIndex).getIpAndPortString(),
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD);
  }

  private static void deleteRecursively(final File file) {
    final File[] children = file.listFiles();
    if (children != null) {
      for (final File child : children) {
        deleteRecursively(child);
      }
    }
    file.delete();
  }
}
