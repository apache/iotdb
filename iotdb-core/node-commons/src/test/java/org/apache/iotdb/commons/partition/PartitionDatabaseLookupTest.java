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

package org.apache.iotdb.commons.partition;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.partition.executor.hash.BKDRHashExecutor;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.junit.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

public class PartitionDatabaseLookupTest {

  private static final String EXECUTOR_CLASS = BKDRHashExecutor.class.getName();
  private static final int SERIES_SLOT_NUM = 1000;

  @Test
  public void testDataPartitionIgnoresTableModelRootDatabase() {
    final IDeviceID dbTreeDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.db.d1");
    final IDeviceID otherTreeDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.other.d1");
    final TSeriesPartitionSlot slot =
        new BKDRHashExecutor(SERIES_SLOT_NUM).getSeriesPartitionSlot(dbTreeDevice);
    final TTimePartitionSlot timeSlot = new TTimePartitionSlot(0);
    final TRegionReplicaSet tableReplicaSet =
        new TRegionReplicaSet(
            new TConsensusGroupId(TConsensusGroupType.DataRegion, 1), Collections.emptyList());
    final TRegionReplicaSet treeReplicaSet =
        new TRegionReplicaSet(
            new TConsensusGroupId(TConsensusGroupType.DataRegion, 2), Collections.emptyList());

    // Place table database "root" first so iteration hits it before tree database "root.db".
    final Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>>
        partitionMap = new LinkedHashMap<>();
    partitionMap.put(
        "root",
        Collections.singletonMap(
            slot, Collections.singletonMap(timeSlot, Collections.singletonList(tableReplicaSet))));
    partitionMap.put(
        "root.db",
        Collections.singletonMap(
            slot, Collections.singletonMap(timeSlot, Collections.singletonList(treeReplicaSet))));

    final DataPartition dataPartition =
        new DataPartition(partitionMap, EXECUTOR_CLASS, SERIES_SLOT_NUM);

    assertEquals("root.db", dataPartition.getDatabaseNameByDevice(dbTreeDevice));
    assertEquals(
        treeReplicaSet, dataPartition.getDataRegionReplicaSetForWriting(dbTreeDevice, timeSlot));
    assertNull(dataPartition.getDatabaseNameByDevice(otherTreeDevice));
  }

  @Test
  public void testSchemaPartitionIgnoresTableModelRootDatabase() {
    final IDeviceID dbTreeDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.db.d1");
    final IDeviceID otherTreeDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.other.d1");
    final TSeriesPartitionSlot dbSlot =
        new BKDRHashExecutor(SERIES_SLOT_NUM).getSeriesPartitionSlot(dbTreeDevice);
    final TSeriesPartitionSlot otherSlot =
        new BKDRHashExecutor(SERIES_SLOT_NUM).getSeriesPartitionSlot(otherTreeDevice);
    final TRegionReplicaSet tableReplicaSet =
        new TRegionReplicaSet(
            new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 1), Collections.emptyList());
    final TRegionReplicaSet treeReplicaSet =
        new TRegionReplicaSet(
            new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 2), Collections.emptyList());

    // Place table database "root" first so iteration hits it before tree database "root.db".
    final Map<TSeriesPartitionSlot, TRegionReplicaSet> tableSlots = new LinkedHashMap<>();
    tableSlots.put(dbSlot, tableReplicaSet);
    tableSlots.put(otherSlot, tableReplicaSet);

    final Map<String, Map<TSeriesPartitionSlot, TRegionReplicaSet>> partitionMap =
        new LinkedHashMap<>();
    partitionMap.put("root", tableSlots);
    partitionMap.put("root.db", Collections.singletonMap(dbSlot, treeReplicaSet));

    final SchemaPartition schemaPartition =
        new SchemaPartition(partitionMap, EXECUTOR_CLASS, SERIES_SLOT_NUM);

    assertEquals(treeReplicaSet, schemaPartition.getSchemaRegionReplicaSet(dbTreeDevice));
    assertThrows(
        RuntimeException.class, () -> schemaPartition.getSchemaRegionReplicaSet(otherTreeDevice));
  }
}
