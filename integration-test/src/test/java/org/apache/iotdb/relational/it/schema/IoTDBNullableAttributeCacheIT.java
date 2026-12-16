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
package org.apache.iotdb.relational.it.schema;

import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.confignode.manager.lease.ClusterCachePropagator;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.relational.it.schema.fault.MetadataFaultController.Node;
import org.apache.iotdb.rpc.TSStatusCode;

import org.awaitility.Awaitility;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category(TableClusterIT.class)
public class IoTDBNullableAttributeCacheIT extends TableMetadataPropagationTestBase {
  @Test
  public void testLocalWriteWhileDisjunctionFillsCache() throws Exception {
    createMeterTable("local_projected_fill");
    update("INSERT INTO meters(time,tenant,site,meter,color,v) VALUES(1,'n','a','1','blue',1)");
    DataNodeWrapper owner = schemaRegionOwner();
    String from =
        " FROM "
            + database
            + ".meters WHERE tenant='n' AND ((site='a' AND meter='1') OR (site='b' AND meter='2'))";
    Node node = NODES.get(owner);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      for (String oldValue : new String[] {null, "previous"}) {
        if (oldValue != null) {
          update("UPDATE meters SET label='previous' WHERE tenant='n'");
        }
        update("CLEAR ATTRIBUTE CACHE");
        node.arm(FILL, "HOLD_FIRST", database);
        Future<String> inFlight = executor.submit(() -> readProjectedValue(owner, "label", from));
        try {
          node.awaitHeld(FILL);
          update("UPDATE meters SET label='new' WHERE tenant='n' AND site='a' AND meter='1'");
        } finally {
          node.release(FILL);
        }
        assertEquals(oldValue, inFlight.get(30, TimeUnit.SECONDS));
        assertEquals("new", readProjectedValue(owner, "label", from));
        assertEquals("blue", readProjectedValue(owner, "color", from));
        node.reset();
      }
      // Reuse the same name after DDL. The first read must see the new column's stored value.
      update("ALTER TABLE meters DROP COLUMN label");
      update("ALTER TABLE meters ADD COLUMN label STRING ATTRIBUTE");
      update("UPDATE meters SET label='recreated' WHERE tenant='n'");
      assertEquals("recreated", readProjectedValue(owner, "label", from));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testRemoteAttributeUpdateAfterDisjunctionFetch() throws Exception {
    createMeterTable("remote_prefix_fill");
    DataNodeWrapper owner = allocateOwner();
    DataNodeWrapper remote = otherDataNode(owner);
    try (Connection c = connection(owner);
        Statement s = c.createStatement()) {
      s.execute("USE " + database);
      insertMeters(s);
      Node reader = NODES.get(remote);
      reader.arm(FILL, "OBSERVE", database);
      List<MeterRow> original =
          List.of(new MeterRow("retired", 1), new MeterRow("B", 2), new MeterRow("C", 3));
      assertEquals(original, readMeters(remote));
      String fills = reader.status(FILL).get("matches");
      assertTrue(Long.parseLong(fills) > 0);
      assertEquals(original, readMeters(remote));
      assertEquals(fills, reader.status(FILL).get("matches"));
      s.execute("UPDATE meters SET label='new' WHERE tenant='n' AND site='a' AND meter='1'");
      Awaitility.await()
          .atMost(20, TimeUnit.SECONDS)
          .untilAsserted(
              () ->
                  assertEquals(
                      List.of(new MeterRow("new", 1), new MeterRow("B", 2), new MeterRow("C", 3)),
                      readMeters(remote)));
      assertEquals(fills, reader.status(FILL).get("matches"));
    }
  }

  @Test
  public void testDeleteAndRecreateWhileDisjunctionFillsCache() throws Exception {
    createMeterTable("recreated_device_fill");
    try (Connection c = EnvFactory.getEnv().getTableConnection();
        Statement s = c.createStatement()) {
      s.execute("USE " + database);
      insertMeters(s);
    }
    DataNodeWrapper owner = schemaRegionOwner();
    Node reader = NODES.get(owner);
    update("CLEAR ATTRIBUTE CACHE");
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      reader.arm(FILL, "HOLD_FIRST", database);
      Future<List<MeterRow>> inFlight = executor.submit(() -> readMeters(owner));
      try {
        reader.awaitHeld(FILL);
        update("DELETE DEVICES FROM meters WHERE tenant='n' AND site='a' AND meter='1'");
        update("INSERT INTO meters(time,tenant,site,meter,v) VALUES(2,'n','a','1',10)");
      } finally {
        reader.release(FILL);
      }
      inFlight.get(30, TimeUnit.SECONDS);
      assertEquals(
          List.of(new MeterRow("B", 2), new MeterRow("C", 3), new MeterRow(null, 10)),
          readMeters(owner));
    } finally {
      executor.shutdownNow();
    }
  }

  private DataNodeWrapper allocateOwner() throws Exception {
    // Allocate the only SchemaRegion without a device read on either DataNode. A point
    // lookup on the remote coordinator would already subscribe it to attribute updates.
    try (SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) EnvFactory.getEnv().getLeaderConfigNodeConnection()) {
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client
              .getOrCreateSchemaPartitionTableWithSlots(
                  Map.of(database, List.of(new TSeriesPartitionSlot(0))))
              .getStatus()
              .getCode());
    }
    return schemaRegionOwner();
  }

  @Test
  public void testQueuedUpdateAfterRecreate() throws Exception {
    createMeterTable("remote_recreate");
    DataNodeWrapper owner = allocateOwner();
    DataNodeWrapper remote = otherDataNode(owner);
    try (Connection c = connection(owner);
        Statement s = c.createStatement()) {
      s.execute("USE " + database);
      insertMeters(s);
      Node reader = NODES.get(remote);

      // Block a separate point lookup so its outstanding query delays remote attribute updates.
      s.execute("INSERT INTO meters(time,tenant,site,meter,label,v) VALUES(1,'n','d','4','D',1)");
      String point = " FROM " + database + ".meters WHERE tenant='n' AND site='d' AND meter='4'";
      reader.arm(FILL, "HOLD_FIRST", database);
      reader.arm(ACCEPT, "OBSERVE", database, "label=stale;");
      String invalidate = "invalidateAttributes:enter";
      reader.arm(invalidate, "OBSERVE", database);
      ExecutorService executor = Executors.newSingleThreadExecutor();
      Future<String> inFlight = executor.submit(() -> readProjectedValue(remote, "label", point));
      List<MeterRow> fresh =
          List.of(new MeterRow("B", 2), new MeterRow("C", 3), new MeterRow(null, 10));
      try {
        reader.awaitHeld(FILL);
        s.execute("UPDATE meters SET label='stale' WHERE tenant='n' AND site='a' AND meter='1'");
        awaitMatches(reader, ACCEPT);
        awaitEmpty(NODES.get(owner));
        assertEquals("0", reader.status(invalidate).get("matches"));
        s.execute("DELETE DEVICES FROM meters WHERE tenant='n' AND site='a' AND meter='1'");
        s.execute("INSERT INTO meters(time,tenant,site,meter,v) VALUES(2,'n','a','1',10)");
        assertEquals(fresh, readMeters(remote));
      } finally {
        reader.release(FILL);
        finish(executor);
      }
      assertEquals("D", inFlight.get(30, TimeUnit.SECONDS));
      awaitMatches(reader, invalidate);
      assertEquals(fresh, readMeters(remote));
      assertEquals(fresh, readMeters(remote));
    }
  }

  @Test
  public void testRemoteBatchArrivesAfterRecreate() throws Exception {
    createMeterTable("or_inflight");
    DataNodeWrapper owner = allocateOwner();
    DataNodeWrapper remote = otherDataNode(owner);
    try (Connection c = connection(owner);
        Statement s = c.createStatement()) {
      s.execute("USE " + database);
      insertMeters(s);
      Node reader = NODES.get(remote);
      // Subscribe with a point read regardless of how the subsequent disjunction is executed.
      s.execute("INSERT INTO meters(time,tenant,site,meter,label,v) VALUES(1,'n','d','4','D',1)");
      String point = " FROM " + database + ".meters WHERE tenant='n' AND site='d' AND meter='4'";
      assertEquals("D", readProjectedValue(remote, "label", point));
      assertEquals(new MeterRow("retired", 1), readMeters(remote).get(0));
      awaitEmpty(NODES.get(owner));
      // Stop the update at RPC entry, before handleAttributeUpdate can enqueue it.
      reader.arm(UPDATE, "HOLD_FIRST", database, "label=stale;");
      reader.arm(CONTAINER, "OBSERVE", database);
      List<MeterRow> fresh =
          List.of(new MeterRow("B", 2), new MeterRow("C", 3), new MeterRow(null, 10));
      try {
        s.execute("UPDATE meters SET label='stale' WHERE tenant='n' AND site='a' AND meter='1'");
        reader.awaitHeld(UPDATE);
        assertEquals("detail", reader.status(UPDATE).get("batchType"));
        s.execute("DELETE DEVICES FROM meters WHERE tenant='n' AND site='a' AND meter='1'");
        s.execute("INSERT INTO meters(time,tenant,site,meter,v) VALUES(2,'n','a','1',10)");
        assertEquals(fresh, readMeters(remote));
        assertEquals("0", reader.status(CONTAINER).get("matches"));
      } finally {
        reader.release(UPDATE);
      }
      awaitFinished(reader, UPDATE);
      awaitEmpty(NODES.get(owner));
      // The first connection after delivery must already see the new lifetime.
      assertEquals(fresh, readMeters(remote));
      assertEquals(fresh, readMeters(remote));

      // A later write to the same TAGs must update the warm entry without a schema fetch.
      reader.reset();
      reader.arm(FILL, "OBSERVE", database);
      reader.arm(UPDATE, "OBSERVE", database, "label=current;");
      s.execute("UPDATE meters SET label='current' WHERE tenant='n' AND site='a' AND meter='1'");
      awaitFinished(reader, UPDATE);
      awaitEmpty(NODES.get(owner));
      assertEquals(new MeterRow("current", 10), readMeters(remote).get(2));
      assertEquals("0", reader.status(FILL).get("matches"));
    }
  }

  @Test
  public void testFirstRegistrationOrdering() throws Exception {
    createMeterTable("remote_callback");
    DataNodeWrapper owner = allocateOwner();
    DataNodeWrapper remote = otherDataNode(owner);
    try (Connection c = connection(owner);
        Statement s = c.createStatement()) {
      s.execute("USE " + database);
      insertMeters(s);
      Node reader = NODES.get(remote);

      // Hold the first dispatch success callback after the remote fragment has started.
      String hook = "processFragment:enter";
      Node writer = NODES.get(owner);
      reader.arm(hook, "HOLD_FIRST", "");
      reader.arm(UPDATE, "OBSERVE", database, "label=new;");
      String materialized = "transformToTsBlockColumns:exit";
      long start = writer.count(materialized);
      ExecutorService executor = Executors.newSingleThreadExecutor();
      Future<List<MeterRow>> inFlight = executor.submit(() -> readMeters(remote));
      try {
        reader.awaitHeld(hook);
        Awaitility.await()
            .atMost(10, TimeUnit.SECONDS)
            .until(() -> writer.count(materialized) >= start + 3);
        s.execute("UPDATE meters SET label='new' WHERE tenant='n' AND site='a' AND meter='1'");
        awaitMatches(reader, UPDATE);
        awaitEmpty(writer);
      } finally {
        reader.release(hook);
        finish(executor);
      }
      List<MeterRow> old = inFlight.get(30, TimeUnit.SECONDS);
      assertEquals(new MeterRow("retired", 1), old.get(0));
      List<MeterRow> fresh =
          List.of(new MeterRow("new", 1), new MeterRow("B", 2), new MeterRow("C", 3));
      assertEquals(fresh, readMeters(remote));
      assertEquals(fresh, readMeters(remote));
    }
  }

  private void createMeterTable(String name) throws SQLException {
    database = name;
    try (Connection c = EnvFactory.getEnv().getTableConnection();
        Statement s = c.createStatement()) {
      s.execute("CREATE DATABASE " + database);
      s.execute(
          "CREATE TABLE "
              + database
              + ".meters(tenant STRING TAG, site STRING TAG, meter STRING TAG, color STRING ATTRIBUTE, label STRING ATTRIBUTE, v INT32 FIELD)");
    }
  }

  private static void insertMeters(Statement s) throws SQLException {
    s.execute(
        "INSERT INTO meters(time,tenant,site,meter,label,v) VALUES "
            + "(1,'n','a','1','retired',1),(1,'n','b','2','B',2),(1,'n','c','3','C',3)");
  }

  private record MeterRow(String label, int value) {}

  private List<MeterRow> readMeters(DataNodeWrapper node) throws SQLException {
    try (Connection c = connection(node);
        Statement s = c.createStatement();
        ResultSet rows =
            s.executeQuery(
                "SELECT label,v FROM "
                    + database
                    + ".meters WHERE tenant='n' AND ((site='a' AND meter='1') OR (site='b' AND meter='2')"
                    + " OR (site='c' AND meter='3')) ORDER BY v")) {
      List<MeterRow> result = new ArrayList<>();
      while (rows.next()) {
        result.add(new MeterRow(rows.getString(1), rows.getInt(2)));
      }
      return result;
    }
  }

  private static String readProjectedValue(DataNodeWrapper node, String attribute, String from)
      throws Exception {
    try (Connection c = connection(node);
        Statement s = c.createStatement();
        ResultSet rows = s.executeQuery("SELECT " + attribute + ",v" + from)) {
      assertTrue(rows.next());
      assertEquals(1, rows.getInt(2));
      String value = rows.getString(1);
      assertFalse(rows.next());
      return value;
    }
  }

  // Devices cached on both DataNodes before the first ATTRIBUTE column must read its later update.
  @Test
  public void testUpdateAfterAddingFirstAttributeColumn() throws Exception {
    database = "metadata_first_attribute";
    final List<DataNodeWrapper> dataNodes = EnvFactory.getEnv().getDataNodeWrapperList();
    final DataNodeWrapper cacheNode = dataNodes.get(0);
    try (Connection connection = connection(cacheNode);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + database);
      statement.execute("USE " + database);
      statement.execute("CREATE TABLE sensor (device STRING TAG, reading INT32 FIELD)");
      statement.execute("INSERT INTO sensor(time,device,reading) VALUES(1,'d0',10)");
    }

    try (Connection connection = connection(dataNodes.get(1));
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + database);
      statement.execute("INSERT INTO sensor(time,device,reading) VALUES(2,'d0',20)");
    }

    for (DataNodeWrapper dataNode : dataNodes) {
      try (Connection connection = connection(dataNode);
          Statement statement = connection.createStatement()) {
        statement.execute("FLUSH");
      }
    }

    try (Connection connection = connection(cacheNode);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + database);
      statement.execute("ALTER TABLE sensor ADD COLUMN changing STRING ATTRIBUTE");
      statement.execute("UPDATE sensor SET changing='after-ddl' WHERE device='d0'");
    }

    Awaitility.await()
        .atMost(20, TimeUnit.SECONDS)
        .untilAsserted(
            () ->
                TestUtils.tableResultSetEqualTestUnordered(
                    "SELECT changing, reading FROM sensor WHERE device='d0'",
                    new String[] {"changing", "reading"},
                    new String[] {"after-ddl,10,", "after-ddl,20,"},
                    database));
  }

  /** an unacked node keeps renewing and cannot be treated as fenced. */
  @Test
  public void testMissingInvalidationWithLiveLease() throws Exception {
    invalidationFailure(false);
  }

  /** Same topology and boundary, with successful execution followed by a lost transport ACK. */
  @Test
  public void testLostInvalidationAckWithLiveLease() throws Exception {
    invalidationFailure(true);
  }

  private void invalidationFailure(boolean loseAck) throws Exception {
    create(loseAck ? "metadata_lost_ack" : "metadata_lost_request", 2);
    DataNodeWrapper remote = remote();
    Node target = NODES.get(remote);
    warm(remote, 2);
    Map<String, String> lease = target.lease();
    String hook = loseAck ? ACK : INVALIDATE;
    target.arm(hook, "DROP", database);
    for (Node node : NODES.values()) {
      node.arm(DELETE, "OBSERVE", TABLE);
    }
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Future<SQLException> ddl =
        executor.submit(
            () -> {
              try {
                update("ALTER TABLE sensor DROP COLUMN changing");
                return null;
              } catch (SQLException e) {
                return e;
              } catch (Exception e) {
                throw new AssertionError("DDL failed to converge after restoring its RPC", e);
              }
            });
    try {
      awaitMatches(target, hook);
      try (Connection connection = connection(remote);
          Statement statement = connection.createStatement();
          ResultSet result =
              statement.executeQuery(
                  "SELECT kept, reading FROM " + database + ".sensor WHERE device='d0'")) {
        TestUtils.assertResultSetEqualUnordered(
            result, "kept,reading,", java.util.Collections.singletonList("keep-0,10,"));
      }
      long start = System.nanoTime();
      long fenceMs = Long.parseLong(target.lease().get("threshold"));
      long proceedMs = fenceMs + ClusterCachePropagator.DEFAULT_PROCEED_MARGIN_MS;
      long observationMs =
          proceedMs
              + ClusterCachePropagator.BROADCAST_RPC_TIMEOUT_MS
                  * ClusterCachePropagator.BROADCAST_RPC_RETRY
              + 500;
      // Cross the coordinator's proceed deadline, while every heartbeat is still delivered.
      // This is an invariant checked on each poll, not a sleep used to guess a DDL phase.
      Awaitility.await()
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .atMost(observationMs + 5_000, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                assertLease(target, lease);
                if (ddl.isDone()) {
                  assertNull("The asynchronous drop must be accepted", ddl.get());
                }
                for (Node node : NODES.values()) {
                  assertEquals(
                      "Region deletion crossed the invalidation barrier",
                      "0",
                      node.status(DELETE).get("matches"));
                }
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                return elapsed > proceedMs + 500 && (ddl.isDone() || elapsed > observationMs);
              });
      assertTrue(Long.parseLong(target.status(hook).get("dropped")) > 1);
      assertTrue(
          "The target must continue renewing its live metadata lease",
          Long.parseLong(target.lease().get("heartbeats"))
              > Long.parseLong(lease.get("heartbeats")));
      if (loseAck) {
        // The exit gate can only be reached after invalidation and release of the schema lock.
        assertTrue(target.count(INVALIDATE) > 0);
      }
      target.release(hook);
      assertNull("The asynchronous drop must be accepted", ddl.get(30, TimeUnit.SECONDS));
      try (Connection connection = connection(remote);
          Statement statement = connection.createStatement()) {
        Awaitility.await()
            .pollInterval(200, TimeUnit.MILLISECONDS)
            .atMost(60, TimeUnit.SECONDS)
            .until(
                () -> {
                  boolean present = false;
                  try (ResultSet result =
                      statement.executeQuery("DESCRIBE " + database + ".sensor DETAILS")) {
                    while (result.next()) {
                      present |= "changing".equals(result.getString(1));
                    }
                  }
                  if (!present) {
                    return true;
                  }
                  // A failed task retains its pre-delete marker. Retrying the drop after restoring
                  // the RPC completes it; a still-running task rejects the overlapping request.
                  try {
                    update("ALTER TABLE sensor DROP COLUMN changing");
                  } catch (SQLException e) {
                    assertTrue(
                        e.getMessage(),
                        e.getErrorCode() == TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()
                            || e.getErrorCode() == TSStatusCode.COLUMN_NOT_EXISTS.getStatusCode());
                  }
                  return false;
                });
        TestUtils.waitForColumnDeletion(statement, database + ".sensor", "changing");
      }
      TestUtils.tableResultSetEqualTestUnordered(
          "SELECT device, kept, reading FROM sensor",
          new String[] {"device", "kept", "reading"},
          new String[] {"d0,keep-0,10,", "d1,keep-1,11,"},
          database);
      update("ALTER TABLE sensor ADD COLUMN changing STRING ATTRIBUTE");
      assertTwoDevices(null, null, true);
      update("UPDATE sensor SET changing='after-ddl' WHERE device='d0'");
      awaitTwoDevices("after-ddl", null, true);
      assertLease(target, lease);
      assertAttributeFilter(1, null);
    } finally {
      target.release(hook);
      finish(executor);
    }
  }

  /** an acknowledged old detail must not retire a newer clear container. */
  @Test
  public void testDegradedAttributeBacklogRecoversWithoutAnotherUpdate() throws Exception {
    create("metadata_attribute_degrade", 16);
    update(
        "CREATE TABLE retained (device STRING TAG, changing STRING ATTRIBUTE, reading INT32 FIELD)");
    update("INSERT INTO retained(time,device,changing,reading) VALUES(1,'keep','retained',99)");
    DataNodeWrapper remote = remote();
    DataNodeWrapper source =
        EnvFactory.getEnv().getDataNodeWrapperList().stream()
            .filter(wrapper -> wrapper != remote)
            .findFirst()
            .get();
    Node target = NODES.get(remote);
    Node sender = NODES.get(source);
    warm(remote, 16);
    Map<String, String> lease = target.lease();
    awaitEmpty(sender);
    sender.arm(OLD_COMMIT, "HOLD_FIRST", database, "changing=old-ack;");
    target.arm(CONTAINER, "OBSERVE", database);
    update("UPDATE sensor SET changing='old-ack' WHERE device='d0'");
    try {
      sender.awaitHeld(OLD_COMMIT);
      Map<String, String> acknowledged = sender.status(OLD_COMMIT);
      assertEquals(acknowledged.toString(), "detail", acknowledged.get("batchType"));
      assertTrue(
          acknowledged.toString(), acknowledged.get("attributes").contains("changing=old-ack;"));
      Map<String, String> baseline = sender.updaters(database);
      assertEquals(baseline.toString(), "1", baseline.get("found"));
      assertTrue(baseline.toString(), Integer.parseInt(baseline.get("detail")) > 0);
      long capacity = Long.parseLong(baseline.get("capacity"));
      assertTrue(
          "This fixture must use a bounded schema budget: " + baseline, capacity < 1_048_576);
      assertEquals("true", baseline.get("allowCreate"));
      long available = capacity - Long.parseLong(baseline.get("usage"));
      assertTrue(
          "The fixture needs room for persistent attributes: " + baseline, available > 32_768);
      // The store and its uncommitted detail both account for these different-device values.
      // Each consumes about 60% of the available budget; dropping the detail relieves pressure.
      int length = (int) (available * 3 / 5 / 16);
      String suffix = String.join("", java.util.Collections.nCopies(length, "x"));
      List<String> attributes = new ArrayList<>();
      for (int i = 0; i < 16; i++) {
        String attribute = "final-" + i + "-" + suffix;
        attributes.add(attribute);
        update("UPDATE sensor SET changing='" + attribute + "' WHERE device='d" + i + "'");
      }
      update("UPDATE sensor SET changing=NULL WHERE device='d0'");
      attributes.set(0, null);
      Map<String, String> degraded = sender.updaters(database);
      assertTrue(
          degraded.toString(),
          Long.parseLong(degraded.get("degrades")) > Long.parseLong(baseline.get("degrades")));
      assertTrue(degraded.toString(), Integer.parseInt(degraded.get("clear")) > 0);
      assertEquals(
          "The old acknowledged batch is still before commit",
          "0",
          sender.status(OLD_COMMIT).get("finished"));
      target.arm(UPDATE, "HOLD_FIRST", database);
      sender.release(OLD_COMMIT);
      target.awaitHeld(UPDATE);
      assertEquals("clear", target.status(UPDATE).get("batchType"));
      assertTrue(
          sender.updaters(database).toString(),
          Integer.parseInt(sender.updaters(database).get("clear")) > 0);
      assertLease(target, lease);
      // From here onwards there are no new UPDATEs until the backlog and cache have recovered.
      target.release(UPDATE);
      awaitFinished(target, UPDATE);
      Awaitility.await()
          .atMost(20, TimeUnit.SECONDS)
          .until(() -> Integer.parseInt(target.status(CONTAINER).get("clear")) > 0);
      awaitEmpty(sender);
      assertDevices(attributes, false);
      TestUtils.tableResultSetEqualTestUnordered(
          "SELECT device, changing, reading FROM retained",
          new String[] {"device", "changing", "reading"},
          new String[] {"keep,retained,99,"},
          database);
      assertLease(target, lease);
      assertEquals("true", sender.updaters(database).get("allowCreate"));
      update("UPDATE sensor SET changing='after-pressure' WHERE device='d1'");
      attributes.set(1, "after-pressure");
      Awaitility.await()
          .atMost(20, TimeUnit.SECONDS)
          .untilAsserted(() -> assertDevices(attributes, false));
      awaitEmpty(sender);
      update("INSERT INTO retained(time,device,changing,reading) VALUES(2,'new','modeled',100)");
      TestUtils.tableResultSetEqualTestUnordered(
          "SELECT device, changing, reading FROM retained",
          new String[] {"device", "changing", "reading"},
          new String[] {"keep,retained,99,", "new,modeled,100,"},
          database);
      assertAttributeFilter(0, null);
    } finally {
      sender.release(OLD_COMMIT);
      if (!target.status(UPDATE).isEmpty()) {
        target.release(UPDATE);
      }
    }
  }
}
