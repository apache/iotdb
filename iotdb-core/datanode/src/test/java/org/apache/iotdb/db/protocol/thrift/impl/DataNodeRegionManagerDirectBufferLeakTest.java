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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.protocol.thrift.impl;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.consensus.IConsensus;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Collections;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class DataNodeRegionManagerDirectBufferLeakTest {

  private static final int SCHEMA_REGION_ID = 9101;
  private static final int DATA_REGION_ID = 9102;
  private static final String DATABASE = "root.direct_buffer_leak";
  private static final DataNodeRegionManager REGION_MANAGER = DataNodeRegionManager.getInstance();

  private IConsensus originalSchemaConsensus;
  private IConsensus originalDataConsensus;

  @BeforeClass
  public static void setUpClass() {
    EnvironmentUtils.envSetUp();
    REGION_MANAGER.init();
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    REGION_MANAGER.clear();
    EnvironmentUtils.cleanEnv();
  }

  @Before
  public void setUp() {
    originalSchemaConsensus = SchemaRegionConsensusImpl.getInstance();
    originalDataConsensus = DataRegionConsensusImpl.getInstance();
  }

  @After
  public void tearDown() {
    SchemaRegionConsensusImpl.setInstance(originalSchemaConsensus);
    DataRegionConsensusImpl.setInstance(originalDataConsensus);
    final SchemaRegionId schemaRegionId = new SchemaRegionId(SCHEMA_REGION_ID);
    if (SchemaEngine.getInstance().getSchemaRegion(schemaRegionId) != null) {
      REGION_MANAGER.deleteSchemaRegion(schemaRegionId);
    }
    final DataRegionId dataRegionId = new DataRegionId(DATA_REGION_ID);
    if (StorageEngine.getInstance().getDataRegion(dataRegionId) != null) {
      REGION_MANAGER.deleteDataRegion(dataRegionId);
    }
  }

  @Test
  public void rollsBackNewSchemaRegionAfterConsensusFailure() throws Exception {
    final SchemaRegionId regionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .doNothing()
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    SchemaRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());

    assertNull(SchemaEngine.getInstance().getSchemaRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());
    assertNotNull(SchemaEngine.getInstance().getSchemaRegion(regionId));
    assertNotNull(REGION_MANAGER.getRegionLock(regionId));
    assertTrue(SystemInfo.getInstance().getDirectBufferMemoryCost() > baseline);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteSchemaRegion(regionId).getCode());
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
  }

  @Test
  public void rollsBackNewDataRegionAfterConsensusFailure() throws ConsensusException {
    final DataRegionId regionId = new DataRegionId(DATA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .doNothing()
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    DataRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());

    assertNull(StorageEngine.getInstance().getDataRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());
    assertNotNull(StorageEngine.getInstance().getDataRegion(regionId));
    assertNotNull(REGION_MANAGER.getRegionLock(regionId));
    assertTrue(SystemInfo.getInstance().getDirectBufferMemoryCost() > baseline);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteDataRegion(regionId).getCode());
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
  }

  @Test
  public void doesNotDeleteRegionThatExistedBeforeConsensusFailure() throws Exception {
    final SchemaRegionId schemaRegionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final DataRegionId dataRegionId = new DataRegionId(DATA_REGION_ID);
    SchemaEngine.getInstance().createSchemaRegion(DATABASE, schemaRegionId);
    StorageEngine.getInstance().createDataRegion(dataRegionId, DATABASE);
    REGION_MANAGER.init();
    final Object schemaRegion = SchemaEngine.getInstance().getSchemaRegion(schemaRegionId);
    final Object dataRegion = StorageEngine.getInstance().getDataRegion(dataRegionId);
    final ReentrantReadWriteLock schemaRegionLock = REGION_MANAGER.getRegionLock(schemaRegionId);
    final ReentrantReadWriteLock dataRegionLock = REGION_MANAGER.getRegionLock(dataRegionId);
    final long allocated = SystemInfo.getInstance().getDirectBufferMemoryCost();

    final IConsensus schemaConsensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .when(schemaConsensus)
        .createLocalPeer(eq(schemaRegionId), anyList());
    SchemaRegionConsensusImpl.setInstance(schemaConsensus);
    final IConsensus dataConsensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .when(dataConsensus)
        .createLocalPeer(eq(dataRegionId), anyList());
    DataRegionConsensusImpl.setInstance(dataConsensus);

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());
    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());

    assertSame(schemaRegion, SchemaEngine.getInstance().getSchemaRegion(schemaRegionId));
    assertSame(dataRegion, StorageEngine.getInstance().getDataRegion(dataRegionId));
    assertSame(schemaRegionLock, REGION_MANAGER.getRegionLock(schemaRegionId));
    assertSame(dataRegionLock, REGION_MANAGER.getRegionLock(dataRegionId));
    assertEquals(allocated, SystemInfo.getInstance().getDirectBufferMemoryCost());

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteSchemaRegion(schemaRegionId).getCode());
    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteDataRegion(dataRegionId).getCode());
  }

  @Test
  public void releasesSchemaRegionEvenWhenConsensusPeerCleanupFails() throws ConsensusException {
    final SchemaRegionId regionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected creation failure"))
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    doThrow(new ConsensusException("injected cleanup failure"))
        .when(consensus)
        .deleteLocalPeer(regionId);
    SchemaRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());

    assertNull(SchemaEngine.getInstance().getSchemaRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);
  }

  private TRegionReplicaSet schemaRegionReplicaSet() {
    return new TRegionReplicaSet(
        new TConsensusGroupId(TConsensusGroupType.SchemaRegion, SCHEMA_REGION_ID),
        Collections.emptyList());
  }

  private TRegionReplicaSet dataRegionReplicaSet() {
    return new TRegionReplicaSet(
        new TConsensusGroupId(TConsensusGroupType.DataRegion, DATA_REGION_ID),
        Collections.emptyList());
  }
}
