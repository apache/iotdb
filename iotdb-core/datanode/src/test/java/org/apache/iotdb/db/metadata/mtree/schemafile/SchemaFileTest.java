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
package org.apache.iotdb.db.metadata.mtree.schemafile;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.commons.schema.node.IMNode;
import org.apache.iotdb.commons.schema.node.role.IDatabaseMNode;
import org.apache.iotdb.commons.schema.node.role.IMeasurementMNode;
import org.apache.iotdb.commons.schema.node.utils.IMNodeFactory;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.schemaengine.SchemaEngineMode;
import org.apache.iotdb.db.schemaengine.schemaregion.logfile.SchemaLogWriter;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.mnode.ICachedMNode;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.mnode.container.ICachedMNodeContainer;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.ISchemaFile;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.RecordUtils;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.SchemaFile;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.SchemaFileConfig;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.WrappedSegment;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.pagemgr.IPageManager;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.pagemgr.PageIOChannel;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.pagemgr.PageManager;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.loader.MNodeFactoryLoader;
import org.apache.iotdb.db.schemaengine.schemaregion.utils.MNodeUtils;
import org.apache.iotdb.db.utils.EnvironmentUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.mnode.container.ICachedMNodeContainer.getCachedMNodeContainer;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

public class SchemaFileTest {

  private static final int TEST_SCHEMA_REGION_ID = 0;
  private static final IMNodeFactory<ICachedMNode> nodeFactory =
      MNodeFactoryLoader.getInstance().getCachedMNodeIMNodeFactory();

  @Before
  public void setUp() {
    CommonDescriptor.getInstance()
        .getConfig()
        .setSchemaEngineMode(SchemaEngineMode.PBTree.toString());
    EnvironmentUtils.envSetUp();
  }

  @After
  public void tearDown() throws Exception {
    EnvironmentUtils.cleanEnv();
    CommonDescriptor.getInstance()
        .getConfig()
        .setSchemaEngineMode(SchemaEngineMode.Memory.toString());
  }

  private void writeMNodeInTest(ISchemaFile st, ICachedMNode node)
      throws IOException, MetadataException {
    ICachedMNodeContainer container = getCachedMNodeContainer(node);
    container.transferAllBufferReceivingToFlushing();
    st.writeMNode(node);
  }

  @Test
  public void testInitialHeaderHandlesShortWrites() throws Exception {
    SchemaFile sf = SchemaFile.initSchemaFile("root.shortHeader", TEST_SCHEMA_REGION_ID);
    sf.close();
    FileChannel channel = mock(FileChannel.class, withSettings().useConstructor());
    setField(SchemaFile.class, sf, "channel", channel);
    ByteBuffer persistedHeader = ByteBuffer.allocate(29);
    when(channel.write(any(ByteBuffer.class), anyLong()))
        .thenAnswer(
            invocation -> {
              ByteBuffer source = invocation.getArgument(0);
              long position = invocation.getArgument(1);
              if (position >= SchemaFileConfig.FILE_HEADER_SIZE) {
                int size = source.remaining();
                source.position(source.limit());
                return size;
              }
              int size = Math.min(3, source.remaining());
              persistedHeader.position((int) position);
              for (int i = 0; i < size; i++) {
                persistedHeader.put(source.get());
              }
              return size;
            });
    try {
      initializeHeader(sf);
      persistedHeader.flip();
      Assert.assertEquals(29, persistedHeader.remaining());
      Assert.assertEquals(0, persistedHeader.getInt());
      Assert.assertEquals(Long.MAX_VALUE, persistedHeader.getLong());
      Assert.assertEquals(0, persistedHeader.get());
      Assert.assertEquals(-1, persistedHeader.getInt());
      Assert.assertEquals(0L, persistedHeader.getLong());
      Assert.assertEquals(SchemaFileConfig.SCHEMA_FILE_VERSION, persistedHeader.getInt());
    } finally {
      sf.close();
    }
  }

  @Test
  public void testInitialHeaderWriteWithNoProgressFails() throws Exception {
    SchemaFile sf = SchemaFile.initSchemaFile("root.zeroHeaderWrite", TEST_SCHEMA_REGION_ID);
    sf.close();
    FileChannel channel = mock(FileChannel.class, withSettings().useConstructor());
    setField(SchemaFile.class, sf, "channel", channel);
    IOException fallbackFailure = new IOException("Header write was retried");
    int[] headerWriteCalls = {0};
    when(channel.write(any(ByteBuffer.class), anyLong()))
        .thenAnswer(
            invocation -> {
              ByteBuffer source = invocation.getArgument(0);
              long position = invocation.getArgument(1);
              if (position >= SchemaFileConfig.FILE_HEADER_SIZE) {
                int size = source.remaining();
                source.position(source.limit());
                return size;
              }
              headerWriteCalls[0]++;
              if (headerWriteCalls[0] > 1) {
                throw fallbackFailure;
              }
              return 0;
            });

    try {
      initializeHeader(sf);
      Assert.fail("Header write with no progress must abort initialization");
    } catch (InvocationTargetException e) {
      Assert.assertEquals(1, headerWriteCalls[0]);
      Assert.assertEquals(
          UtilMessages.EXCEPTION_FILE_CHANNEL_WRITE_MADE_NO_PROGRESS_B0F24ACD,
          e.getCause().getMessage());
    }
  }

  @Test
  public void testClearPersistsHeaderForReopen() throws Exception {
    SchemaFile sf = SchemaFile.initSchemaFile("root.clearedHeader", TEST_SCHEMA_REGION_ID);
    sf.clear();

    FileChannel channel = (FileChannel) getField(SchemaFile.class, sf, "channel");
    ByteBuffer persistedHeader = ByteBuffer.allocate(SchemaFileConfig.FILE_HEADER_SIZE);
    long position = 0;
    while (persistedHeader.hasRemaining()) {
      int read = channel.read(persistedHeader, position);
      Assert.assertTrue("Header must be present after clear", read > 0);
      position += read;
    }
    persistedHeader.flip();
    Assert.assertEquals(0, persistedHeader.getInt());
    Assert.assertEquals(Long.MAX_VALUE, persistedHeader.getLong());
    Assert.assertEquals(0, persistedHeader.get());
    Assert.assertEquals(-1, persistedHeader.getInt());
    Assert.assertEquals(0L, persistedHeader.getLong());
    Assert.assertEquals(SchemaFileConfig.SCHEMA_FILE_VERSION, persistedHeader.getInt());

    sf.close();

    SchemaFile reopened = SchemaFile.loadSchemaFile("root.clearedHeader", TEST_SCHEMA_REGION_ID);
    try {
      Assert.assertNotNull(reopened.init());
    } finally {
      reopened.close();
    }
  }

  @Test
  public void testInitialHeaderWriteFailureClosesResources() throws Exception {
    IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    String originalProtocol = config.getSchemaRegionConsensusProtocolClass();
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.SIMPLE_CONSENSUS);
    try {
      assertInitialHeaderWriteFailureClosesResources();
    } finally {
      config.setSchemaRegionConsensusProtocolClass(originalProtocol);
    }
  }

  @Test
  public void testInitialPageWriteFailureTruncatesFileAndClosesChannel() throws Exception {
    IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    String originalProtocol = config.getSchemaRegionConsensusProtocolClass();
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.SIMPLE_CONSENSUS);
    try {
      SchemaFile sf = SchemaFile.initSchemaFile("root.failedPage", TEST_SCHEMA_REGION_ID);
      sf.close();
      FileChannel channel = mock(FileChannel.class, withSettings().useConstructor());
      setField(SchemaFile.class, sf, "channel", channel);
      IOException failure = new IOException("Injected initial page write failure");
      when(channel.write(any(ByteBuffer.class), anyLong()))
          .thenAnswer(
              invocation -> {
                long position = invocation.getArgument(1);
                if (position >= SchemaFileConfig.FILE_HEADER_SIZE) {
                  throw failure;
                }
                ByteBuffer source = invocation.getArgument(0);
                int size = source.remaining();
                source.position(source.limit());
                return size;
              });

      try {
        initializeHeader(sf);
        Assert.fail("Initial page write failure must abort initialization");
      } catch (InvocationTargetException e) {
        Assert.assertSame(failure, e.getCause());
      }
      verify(channel).truncate(0);
      Assert.assertFalse(channel.isOpen());
      Assert.assertNull(getField(SchemaFile.class, sf, "pageManager"));
    } finally {
      config.setSchemaRegionConsensusProtocolClass(originalProtocol);
    }
  }

  private void assertInitialHeaderWriteFailureClosesResources() throws Exception {
    SchemaFile sf = SchemaFile.initSchemaFile("root.failedHeader", TEST_SCHEMA_REGION_ID);
    sf.close();
    FileChannel channel = mock(FileChannel.class, withSettings().useConstructor());
    setField(SchemaFile.class, sf, "channel", channel);
    IOException failure = new IOException("Injected header write failure");
    when(channel.write(any(ByteBuffer.class), anyLong()))
        .thenAnswer(
            invocation -> {
              ByteBuffer source = invocation.getArgument(0);
              long position = invocation.getArgument(1);
              if (position == 0) {
                throw failure;
              }
              int size = source.remaining();
              source.position(source.limit());
              return size;
            });
    try {
      initializeHeader(sf);
      Assert.fail("Header write failure must abort initialization");
    } catch (InvocationTargetException e) {
      Assert.assertSame(failure, e.getCause());
    }
    Object manager = getField(SchemaFile.class, sf, "pageManager");
    Object pageIO = getField(PageManager.class, manager, "pageIOChannel");
    FileChannel readChannel = (FileChannel) getField(PageIOChannel.class, pageIO, "readChannel");
    Object logWriter = getField(PageIOChannel.class, pageIO, "logWriter");
    FileChannel logChannel =
        (FileChannel) getField(SchemaLogWriter.class, logWriter, "fileChannel");
    verify(channel).truncate(0);
    Assert.assertFalse(channel.isOpen());
    Assert.assertFalse(readChannel.isOpen());
    Assert.assertFalse(logChannel.isOpen());
  }

  @Test
  public void testCloseClosesChannelWhenPageManagerCloseFails() throws Exception {
    SchemaFile sf = SchemaFile.initSchemaFile("root.closeFailure", TEST_SCHEMA_REGION_ID);
    sf.close();
    FileChannel channel = mock(FileChannel.class, withSettings().useConstructor());
    IPageManager manager = mock(IPageManager.class);
    setField(SchemaFile.class, sf, "channel", channel);
    setField(SchemaFile.class, sf, "pageManager", manager);
    when(manager.getLastPageIndex()).thenReturn(0);
    when(channel.write(any(ByteBuffer.class), anyLong()))
        .thenAnswer(
            invocation -> {
              ByteBuffer source = invocation.getArgument(0);
              int size = source.remaining();
              source.position(source.limit());
              return size;
            });
    IOException failure = new IOException("Injected page manager close failure");
    doThrow(failure).when(manager).close();

    try {
      sf.close();
      Assert.fail("Page manager close failure must be reported");
    } catch (IOException e) {
      Assert.assertSame(failure, e);
    }
    verify(channel).force(true);
    Assert.assertFalse(channel.isOpen());
  }

  private static void initializeHeader(SchemaFile sf) throws Exception {
    Method initialize = SchemaFile.class.getDeclaredMethod("initFileHeader");
    initialize.setAccessible(true);
    initialize.invoke(sf);
  }

  private static Object getField(Class<?> type, Object target, String name) throws Exception {
    Field field = type.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private static void setField(Class<?> type, Object target, String name, Object value)
      throws Exception {
    Field field = type.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  @Test
  public void essentialTestSchemaFile() throws IOException, MetadataException {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.test.vRoot1", TEST_SCHEMA_REGION_ID);
    IDatabaseMNode<ICachedMNode> newSGNode =
        nodeFactory.createDatabaseDeviceMNode(null, "newSG").getAsDatabaseMNode();
    sf.updateDatabaseNode(newSGNode);

    ICachedMNode root = virtualTriangleMTree(5, "root.test");
    ICachedMNode int0 = root.getChild("int0");
    ICachedMNode int1 = root.getChild("int0").getChild("int1");
    ICachedMNode int4 =
        root.getChild("int0").getChild("int1").getChild("int2").getChild("int3").getChild("int4");
    ICachedMNodeContainer.getCachedMNodeContainer(int0)
        .getNewChildBuffer()
        .put("mint1", getMeasurementNode(int0, "mint1", "alas"));

    Iterator<ICachedMNode> ite = getTreeBFT(root);
    while (ite.hasNext()) {
      ICachedMNode curNode = ite.next();
      if (!curNode.isMeasurement()) {
        writeMNodeInTest(sf, curNode);
      }
    }

    ICachedMNodeContainer.getCachedMNodeContainer(int0).getNewChildBuffer().clear();
    addNodeToUpdateBuffer(int0, getMeasurementNode(int0, "mint1", "alas99999"));

    writeMNodeInTest(sf, int0);
    Assert.assertEquals(
        "alas99999", sf.getChildNode(int0, "mint1").getAsMeasurementMNode().getAlias());

    ICachedMNodeContainer.getCachedMNodeContainer(int1).getNewChildBuffer().clear();
    ICachedMNodeContainer.getCachedMNodeContainer(int1)
        .appendMNode(getMeasurementNode(int1, "int1newM", "alas"));
    writeMNodeInTest(sf, int1);
    Assert.assertEquals(
        "alas", sf.getChildNode(int1, "int1newM").getAsMeasurementMNode().getAlias());

    ICachedMNodeContainer.getCachedMNodeContainer(int4).getNewChildBuffer().clear();
    ICachedMNodeContainer.getCachedMNodeContainer(int4)
        .getNewChildBuffer()
        .put("AAAAA", getMeasurementNode(int4, "AAAAA", "alas"));
    writeMNodeInTest(sf, int4);
    Assert.assertEquals("alas", sf.getChildNode(int4, "AAAAA").getAsMeasurementMNode().getAlias());

    ICachedMNodeContainer.getCachedMNodeContainer(int4).getUpdatedChildBuffer().clear();
    addNodeToUpdateBuffer(int4, getMeasurementNode(int4, "AAAAA", "BBBBBB"));
    writeMNodeInTest(sf, int4);
    Assert.assertEquals(
        "BBBBBB", sf.getChildNode(int4, "AAAAA").getAsMeasurementMNode().getAlias());

    ICachedMNodeContainer.getCachedMNodeContainer(int4).getUpdatedChildBuffer().clear();
    ICachedMNodeContainer.getCachedMNodeContainer(int4)
        .getUpdatedChildBuffer()
        .put("finalM191", getMeasurementNode(int4, "finalM191", "ALLLLLLLLLLLLLLLLLLLLfinalM191"));
    writeMNodeInTest(sf, int4);
    Assert.assertEquals(
        "ALLLLLLLLLLLLLLLLLLLLfinalM191",
        sf.getChildNode(int4, "finalM191").getAsMeasurementMNode().getAlias());

    sf.close();

    ISchemaFile nsf = SchemaFile.loadSchemaFile("root.test.vRoot1", TEST_SCHEMA_REGION_ID);
    Assert.assertEquals(
        "alas99999", nsf.getChildNode(int0, "mint1").getAsMeasurementMNode().getAlias());
    Assert.assertEquals(
        "alas", nsf.getChildNode(int1, "int1newM").getAsMeasurementMNode().getAlias());
    Assert.assertEquals(
        "BBBBBB", nsf.getChildNode(int4, "AAAAA").getAsMeasurementMNode().getAlias());
    Assert.assertEquals(
        "ALLLLLLLLLLLLLLLLLLLLfinalM191",
        nsf.getChildNode(int4, "finalM191").getAsMeasurementMNode().getAlias());
    nsf.close();
  }

  @Test
  public void testVerticalTree() throws MetadataException, IOException {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.sgvt.vt", TEST_SCHEMA_REGION_ID);
    IDatabaseMNode<ICachedMNode> databaseNode =
        nodeFactory.createDatabaseDeviceMNode(null, "sg").getAsDatabaseMNode();
    sf.updateDatabaseNode(databaseNode);

    ICachedMNode root = getVerticalTree(100, "VT");
    Iterator<ICachedMNode> ite = getTreeBFT(root);
    while (ite.hasNext()) {
      writeMNodeInTest(sf, ite.next());
    }

    ICachedMNode vt1 = getNode(root, "root.VT_0.VT_1");
    ICachedMNode vt4 = getNode(root, "root.VT_0.VT_1.VT_2.VT_3.VT_4");
    ICachedMNodeContainer.getCachedMNodeContainer(vt1).getNewChildBuffer().clear();
    addMeasurementChild(vt1, "newM");
    writeMNodeInTest(sf, vt1);

    ICachedMNode vt0 = getNode(root, "root.VT_0");
    Assert.assertEquals(
        ICachedMNodeContainer.getCachedMNodeContainer(vt1).getSegmentAddress(),
        RecordUtils.getRecordSegAddr(
            getSegment(sf, ICachedMNodeContainer.getCachedMNodeContainer(vt0).getSegmentAddress())
                .getRecord("VT_1")));
    Assert.assertEquals(
        2,
        getSegment(sf, ICachedMNodeContainer.getCachedMNodeContainer(vt1).getSegmentAddress())
            .getKeyOffsetList()
            .size());
    sf.close();

    ISchemaFile nsf = SchemaFile.loadSchemaFile("root.sgvt.vt", TEST_SCHEMA_REGION_ID);

    ICachedMNodeContainer.getCachedMNodeContainer(vt1).getNewChildBuffer().clear();
    ICachedMNodeContainer.getCachedMNodeContainer(vt4).getNewChildBuffer().clear();
    Set<String> newNodes = new HashSet<>();
    for (int i = 0; i < 15; i++) {
      addMeasurementChild(vt1, "r1_" + i);
      addMeasurementChild(vt4, "r4_" + i);
      newNodes.add("r1_" + i);
      newNodes.add("r4_" + i);
    }
    writeMNodeInTest(nsf, vt1);
    writeMNodeInTest(nsf, vt4);

    nsf.close();
    nsf = SchemaFile.loadSchemaFile("root.sgvt.vt", TEST_SCHEMA_REGION_ID);

    Iterator<ICachedMNode> vt1Children = nsf.getChildren(vt1);
    Iterator<ICachedMNode> vt4Children = nsf.getChildren(vt4);

    while (vt1Children.hasNext()) {
      newNodes.remove(vt1Children.next().getName());
    }

    while (vt4Children.hasNext()) {
      newNodes.remove(vt4Children.next().getName());
    }

    Assert.assertTrue(newNodes.isEmpty());

    ICachedMNodeContainer.getCachedMNodeContainer(vt1).getNewChildBuffer().clear();
    ICachedMNodeContainer.getCachedMNodeContainer(vt4).getNewChildBuffer().clear();
    for (int i = 0; i < 660; i++) {
      addMeasurementChild(vt1, "2r1_" + i);
      addMeasurementChild(vt4, "2r4_" + i);
      newNodes.add("2r1_" + i);
      newNodes.add("2r4_" + i);
    }
    writeMNodeInTest(nsf, vt1);
    writeMNodeInTest(nsf, vt4);

    nsf.close();
  }

  @Test
  public void testFlatTree() throws MetadataException, IOException {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.test.vRoot1", TEST_SCHEMA_REGION_ID);

    Iterator<ICachedMNode> ite = getTreeBFT(getFlatTree(6000, "aa"));
    while (ite.hasNext()) {
      ICachedMNode cur = ite.next();
      if (!cur.isMeasurement()) {
        writeMNodeInTest(sf, cur);
      }
    }

    ICachedMNode node = nodeFactory.createInternalMNode(null, "a");
    ICachedMNodeContainer.getCachedMNodeContainer(node).setSegmentAddress(0L);
    List<Integer> tryReadList = Arrays.asList(199, 1999, 2999, 3999, 4999, 5999);
    for (Integer rid : tryReadList) {
      ICachedMNode target = sf.getChildNode(node, "aa" + rid);
      Assert.assertEquals("aa" + rid + "als", target.getAsMeasurementMNode().getAlias());
    }
    sf.close();
  }

  @Test
  public void testGetChildren() throws MetadataException, IOException {
    essentialTestSchemaFile();

    ICachedMNode node = nodeFactory.createInternalMNode(null, "test");
    ICachedMNodeContainer.getCachedMNodeContainer(node)
        .setSegmentAddress(SchemaFile.getGlobalIndex(2, (short) 0));
    ISchemaFile sf = SchemaFile.loadSchemaFile("root.test.vRoot1", TEST_SCHEMA_REGION_ID);

    Iterator<ICachedMNode> res = sf.getChildren(node);
    int cnt = 0;
    while (res.hasNext()) {
      res.next();
      cnt++;
    }
    sf.close();
    Assert.assertEquals(1002, cnt);
  }

  @Test
  public void test2KMeasurement() throws MetadataException, IOException {
    int i = 2000, j = 20;
    ICachedMNode dbNode = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot");
    ISchemaFile sf = SchemaFile.initSchemaFile(dbNode.getName(), TEST_SCHEMA_REGION_ID);

    while (j >= 0) {
      ICachedMNode aDevice = nodeFactory.createDeviceMNode(dbNode, "dev_" + j).getAsMNode();
      dbNode.addChild(aDevice);
      j--;
    }

    writeMNodeInTest(sf, dbNode);

    ICachedMNode meas;
    ICachedMNode dev = dbNode.getChildren().get("dev_2");
    while (i >= 0) {
      meas = getMeasurementNode(dev, "m_" + i, "ma_" + i);
      dev.addChild(meas);
      i--;
    }

    writeMNodeInTest(sf, dev);

    Assert.assertEquals(
        "ma_1994", sf.getChildNode(dev, "m_1994").getAsMeasurementMNode().getAlias());
    Assert.assertEquals("m_19", sf.getChildNode(dev, "ma_19").getName());

    sf.delete(dev);
    Assert.assertNull(sf.getChildNode(dbNode, "dev_2"));
    sf.close();
  }

  @Test
  public void testFlushUpdatedChildWithNegativeSegmentAddress() throws Exception {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    ICachedMNode databaseNode = nodeFactory.createDatabaseDeviceMNode(null, "sg").getAsMNode();
    ICachedMNode device = nodeFactory.createDeviceMNode(databaseNode, "d1").getAsMNode();
    databaseNode.addChild(device);

    writeMNodeInTest(sf, databaseNode);

    // Typical flush order: the parent already has this child record on disk, while the updated
    // child object in memory may still have no valid segment address.
    ICachedMNodeContainer.getCachedMNodeContainer(device).setSegmentAddress(-1L);
    addNodeToUpdateBuffer(databaseNode, device);
    writeMNodeInTest(sf, databaseNode);

    Assert.assertTrue(getSegAddrInContainer(device) >= 0);

    device.addChild(getMeasurementNode(device, "s1", "alias_s1"));
    writeMNodeInTest(sf, device);
    Assert.assertEquals(
        "alias_s1", sf.getChildNode(device, "s1").getAsMeasurementMNode().getAlias());

    long deviceSegmentAddress = getSegAddrInContainer(device);
    sf.close();

    sf = SchemaFile.loadSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    ICachedMNode loadedDevice = sf.getChildNode(databaseNode, "d1");
    Assert.assertEquals(deviceSegmentAddress, getSegAddrInContainer(loadedDevice));
    Assert.assertEquals(
        "alias_s1", sf.getChildNode(loadedDevice, "s1").getAsMeasurementMNode().getAlias());
    sf.close();
  }

  @Test
  public void testMassiveSegment() throws MetadataException, IOException {
    ICachedMNode dbNode = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot");
    fillChildren(dbNode, 500, "MEN", this::supplyEntity);
    ISchemaFile sf = SchemaFile.initSchemaFile(dbNode.getName(), TEST_SCHEMA_REGION_ID);

    // verify operation with massive segment under quadratic complexity
    try {
      writeMNodeInTest(sf, dbNode);
    } finally {
      sf.close();
    }

    ICachedMNode dbNode2 = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot2");
    fillChildren(dbNode2, 5000, "MEN", this::supplyEntity);
    ISchemaFile sf2 = SchemaFile.initSchemaFile(dbNode2.getName(), TEST_SCHEMA_REGION_ID);
    try {
      writeMNodeInTest(sf2, dbNode2);
    } finally {
      sf2.close();
    }

    int cnt = 0;
    sf = SchemaFile.loadSchemaFile(dbNode.getName(), TEST_SCHEMA_REGION_ID);
    Iterator<ICachedMNode> ite = sf.getChildren(dbNode);
    while (ite.hasNext()) {
      cnt++;
      ite.next();
    }
    Assert.assertEquals(cnt, 500);
    sf.close();

    cnt = 0;
    sf = SchemaFile.loadSchemaFile(dbNode2.getName(), TEST_SCHEMA_REGION_ID);
    ite = sf.getChildren(dbNode2);
    while (ite.hasNext()) {
      cnt++;
      ite.next();
    }
    Assert.assertEquals(cnt, 5000);
    sf.close();
  }

  @Test
  public void testDevices() throws MetadataException, IOException {
    int i = 100;
    ICachedMNode dbNode = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot");

    // write with empty entitiy
    while (i >= 0) {
      ICachedMNode aDevice = nodeFactory.createInternalMNode(dbNode, "dev_" + i);
      dbNode.addChild(aDevice);
      i--;
    }

    Iterator<ICachedMNode> orderedTree = getTreeBFT(dbNode);
    ISchemaFile sf = SchemaFile.initSchemaFile(dbNode.getName(), TEST_SCHEMA_REGION_ID);
    ICachedMNodeContainer.getCachedMNodeContainer(dbNode).setSegmentAddress(0L);
    ICachedMNode node = null;
    try {
      while (orderedTree.hasNext()) {
        node = orderedTree.next();
        if (!node.isMeasurement()) {
          writeMNodeInTest(sf, node);
        }
      }

      // update to entity
      i = 100;
      while (i >= 0) {
        long addr = getSegAddrInContainer(dbNode.getChild("dev_" + i));
        ICachedMNode aDevice = nodeFactory.createDeviceMNode(dbNode, "dev_" + i).getAsMNode();
        dbNode.deleteChild(aDevice.getName());
        dbNode.addChild(aDevice);
        moveToUpdateBuffer(dbNode, "dev_" + i);
        ICachedMNodeContainer.getCachedMNodeContainer(aDevice).setSegmentAddress(addr);
        i--;
      }

      orderedTree = getTreeBFT(dbNode);
      while (orderedTree.hasNext()) {
        node = orderedTree.next();
        if (!node.isMeasurement()) {
          writeMNodeInTest(sf, node);
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
      System.out.println(node.getName());
    } finally {
      sf.close();
    }

    // write with few measurement
    for (ICachedMNode etn : dbNode.getChildren().values()) {
      int j = 10;
      while (j >= 0) {
        addMeasurementChild(etn, String.format("mtc_%d_%d", i, j));
        j--;
      }
    }

    orderedTree = getTreeBFT(dbNode);
    sf = SchemaFile.loadSchemaFile(dbNode.getName(), TEST_SCHEMA_REGION_ID);
    try {
      while (orderedTree.hasNext()) {
        node = orderedTree.next();
        if (!node.isMeasurement() && !node.isDatabase()) {
          writeMNodeInTest(sf, node);
          ICachedMNodeContainer.getCachedMNodeContainer(node).getNewChildBuffer().clear();
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
      System.out.println(node.getName());
    } finally {
      sf.close();
    }

    Set<String> resName = new HashSet<>();
    // fill resName set with more measurement
    for (ICachedMNode etn : dbNode.getChildren().values()) {
      int j = 50;
      while (j >= 0) {
        addMeasurementChild(etn, String.format("mtc2_%d_%d", i, j));
        if (Math.random() > 0.5) {
          resName.add(String.format("mtc2_%d_%d", i, j));
        }
        j--;
      }
    }

    // fill arbitraryNode list
    orderedTree = getTreeBFT(dbNode);
    sf = SchemaFile.loadSchemaFile(dbNode.getName(), TEST_SCHEMA_REGION_ID);
    List<ICachedMNode> arbitraryNode = new ArrayList<>();
    try {
      while (orderedTree.hasNext()) {
        node = orderedTree.next();
        if (!node.isMeasurement() && !node.isDatabase()) {
          writeMNodeInTest(sf, node);
          if (Math.random() > 0.5) {
            arbitraryNode.add(node);
          }
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
      System.out.println(node.getName());
    } finally {
      sf.close();
    }

    sf = SchemaFile.loadSchemaFile("sgRoot", TEST_SCHEMA_REGION_ID);

    // verify alias of random measurement
    for (String key : resName) {
      ICachedMNode resNode =
          sf.getChildNode(arbitraryNode.get((int) (arbitraryNode.size() * Math.random())), key);
      Assert.assertTrue(
          resNode.getAsMeasurementMNode().getAlias().equals(resNode.getName() + "alias"));
    }

    // verify children subset of random entity node
    Iterator<ICachedMNode> res =
        sf.getChildren(arbitraryNode.get((int) (arbitraryNode.size() * Math.random())));
    while (res.hasNext()) {
      resName.remove(res.next().getName());
    }

    Assert.assertTrue(resName.isEmpty());
    sf.close();
  }

  @Test
  public void testUpdateOnFullPageSegment() throws MetadataException, IOException {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    ICachedMNode root = getFlatTree(783, "aa");
    Iterator<ICachedMNode> ite = getTreeBFT(root);
    while (ite.hasNext()) {
      ICachedMNode cur = ite.next();
      if (!cur.isMeasurement()) {
        writeMNodeInTest(sf, cur);
      }
    }

    root.getChildren().clear();
    root.addChild(getMeasurementNode(root, "aa0", "updatedupdatednode"));
    ICachedMNodeContainer.getCachedMNodeContainer(root).transferAllBufferReceivingToFlushing();
    ICachedMNodeContainer.getCachedMNodeContainer(root).moveMNodeFromNewChildBufferToCache("aa0");

    ICachedMNodeContainer.getCachedMNodeContainer(root).updateMNode("aa0");

    writeMNodeInTest(sf, root);
    Assert.assertEquals(
        "updatedupdatednode", sf.getChildNode(root, "aa0").getAsMeasurementMNode().getAlias());
    Assert.assertEquals("aa0", sf.getChildNode(root, "updatedupdatednode").getName());

    root.getChildren().clear();

    root.addChild(nodeFactory.createDeviceMNode(root, "ent1").getAsMNode());

    ICachedMNode ent1 = root.getChild("ent1");
    ent1.addChild(getMeasurementNode(ent1, "m1", "m1a"));

    writeMNodeInTest(sf, root);
    writeMNodeInTest(sf, ent1);

    ent1.getChildren().clear();

    ent1.addChild(getMeasurementNode(ent1, "m1", "m1aaaaaa"));
    ICachedMNodeContainer.getCachedMNodeContainer(ent1).transferAllBufferReceivingToFlushing();
    ICachedMNodeContainer.getCachedMNodeContainer(ent1).moveMNodeFromNewChildBufferToCache("m1");
    ICachedMNodeContainer.getCachedMNodeContainer(ent1).updateMNode("m1");

    Assert.assertEquals(
        63, getSegment(sf, getSegAddr(sf, getSegAddrInContainer(ent1), "m1")).size());

    writeMNodeInTest(sf, ent1);

    Assert.assertEquals(
        1020, getSegment(sf, getSegAddr(sf, getSegAddrInContainer(ent1), "m1")).size());

    ent1.getChildren().clear();

    while (ent1.getChildren().size() < 374) {
      addMeasurementChild(ent1, "nc" + ent1.getChildren().size());
    }

    writeMNodeInTest(sf, ent1);
    ent1.getChildren().clear();
    ent1.addChild(getMeasurementNode(ent1, "nc0", "updated_nc0updated_nc0updated_nc0updated_nc0"));
    moveToUpdateBuffer(ent1, "nc0");
    writeMNodeInTest(sf, ent1);

    ent1.getChildren().clear();
    ent1.addChild(getMeasurementNode(ent1, "nc1", "updated_nc1updated_nc1updated_nc1updated_nc1"));
    moveToUpdateBuffer(ent1, "nc1");
    writeMNodeInTest(sf, ent1);

    Assert.assertEquals(
        getSegAddr(sf, getSegAddrInContainer(ent1), "nc1"),
        getSegAddr(sf, getSegAddrInContainer(ent1), "nc0"));

    sf.close();
  }

  @Test
  public void testEstimateSegSize() throws Exception {
    // to test whether estimation of segment size works on edge cases
    /**
     * related methods shall be merged further: {@linkplain SchemaFile#reEstimateSegSize}
     * ,{@linkplain
     * org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.pagemgr.PageManager#reEstimateSegSize}
     */
    ICachedMNode databaseNode = nodeFactory.createDatabaseMNode(null, "mma").getAsMNode();
    ICachedMNode d1 = fillChildren(databaseNode, 300, "d", this::supplyEntity);
    ISchemaFile sf = SchemaFile.initSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    try {
      writeMNodeInTest(sf, databaseNode);

      fillChildren(d1, 46, "s", this::supplyMeasurement);
      writeMNodeInTest(sf, d1);

      moveAllToBuffer(d1);
      moveAllToBuffer(databaseNode);

      // it's an edge case where a wrapped segment need to extend to another page while its expected
      // size
      // measured by insertion batch and existed size at same time.
      fillChildren(databaseNode, 350, "sd", this::supplyEntity);
      writeMNodeInTest(sf, databaseNode);
      fillChildren(d1, 20, "ss", this::supplyMeasurement);
      writeMNodeInTest(sf, d1);

      Iterator<ICachedMNode> verifyChildren = sf.getChildren(d1);
      int cnt = 0;
      while (verifyChildren.hasNext()) {
        cnt++;
        verifyChildren.next();
      }
      Assert.assertEquals(66, cnt);
    } finally {
      sf.close();
    }
  }

  @Test
  public void test2KAlias() throws Exception {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    ICachedMNode databaseNode = nodeFactory.createDatabaseMNode(null, "mma").getAsMNode();
    // 5 devices, each for 200k measurements
    int factor2K = 2000;
    List<ICachedMNode> devs = new ArrayList<>();
    List<List> senList = new ArrayList<>();
    Map<String, String> aliasAns = new HashMap<>();

    try {
      for (int i = 0; i < 5; i++) {
        devs.add(nodeFactory.createDeviceMNode(databaseNode, "d_" + i).getAsMNode());
        databaseNode.addChild(devs.get(i));
      }

      for (ICachedMNode dev : devs) {
        List<ICachedMNode> sens = new ArrayList<>();
        for (int i = 0; i < factor2K; i++) {
          sens.add(getMeasurementNode(dev, "s_" + i, null));
          dev.addChild(sens.get(i));

          if (dev.getName().equals("d_0")) {
            aliasAns.put("s_" + i, "als_" + i);
          }
        }
        senList.add(sens);
      }

      Iterator<ICachedMNode> ite = getTreeBFT(databaseNode);

      ICachedMNode curNode;
      while (ite.hasNext()) {
        curNode = ite.next();
        if (!curNode.isMeasurement()) {
          writeMNodeInTest(sf, curNode);
        }
      }
    } finally {
      sf.sync();
      sf.close();
    }

    sf = SchemaFile.loadSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    try {
      ICachedMNode dev2 = devs.get(2);
      for (ICachedMNode child : dev2.getChildren().values()) {
        child.getAsMeasurementMNode().setAlias(aliasAns.get(child.getName()));
      }

      for (String name : aliasAns.keySet()) {
        moveToUpdateBuffer(dev2, name);
      }

      writeMNodeInTest(sf, dev2);
      sf.sync();
      sf.close();

      sf = SchemaFile.loadSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);

      for (Map.Entry<String, String> entry : aliasAns.entrySet()) {
        Assert.assertEquals(entry.getKey(), sf.getChildNode(dev2, entry.getValue()).getName());
      }

      Iterator<ICachedMNode> children = sf.getChildren(dev2);
      int cnt = 0;
      while (children.hasNext()) {
        cnt++;
        children.next();
      }
      Assert.assertEquals(factor2K, cnt);

    } finally {
      sf.close();
    }
  }

  @Test
  public void testRearrangementWhenInsert() throws MetadataException, IOException {
    ISchemaFile sf = SchemaFile.initSchemaFile("root.sg", TEST_SCHEMA_REGION_ID);
    ICachedMNode root = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot");

    root.getChildren().clear();
    ICachedMNode ent2 = nodeFactory.createDeviceMNode(root, "ent2").getAsMNode();
    ICachedMNode ent3 = nodeFactory.createDeviceMNode(root, "ent3").getAsMNode();
    ICachedMNode ent4 = nodeFactory.createDeviceMNode(root, "ent4").getAsMNode();
    root.addChild(ent2);
    root.addChild(ent3);
    root.addChild(ent4);

    while (ent4.getChildren().size() < 19) {
      ent4.addChild(
          getMeasurementNode(
              ent4, "e4m" + ent4.getChildren().size(), "e4malais" + ent4.getChildren().size()));
    }

    writeMNodeInTest(sf, root);
    writeMNodeInTest(sf, ent4);

    ent4.getChildren().clear();
    ent4.addChild(
        getMeasurementNode(
            ent4,
            "e4m0",
            "updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_updated_"));
    moveToUpdateBuffer(ent4, "e4m0");
    writeMNodeInTest(sf, ent4);

    while (ent2.getChildren().size() < 19) {
      ent2.addChild(
          getMeasurementNode(
              ent2, "e2m" + ent2.getChildren().size(), "e2malais" + ent2.getChildren().size()));
    }
    writeMNodeInTest(sf, ent2);

    while (ent3.getChildren().size() < 180) {
      ent3.addChild(
          getMeasurementNode(
              ent3, "e3m" + ent3.getChildren().size(), "e3malais" + ent3.getChildren().size()));
    }
    writeMNodeInTest(sf, ent3);

    ent2.getChildren().clear();
    while (ent2.getChildren().size() < 70) {
      ent2.addChild(
          getMeasurementNode(
              ent2, "e2ms" + ent2.getChildren().size(), "e2is_s2_" + ent2.getChildren().size()));
    }
    writeMNodeInTest(sf, ent2);

    Assert.assertEquals(
        getSegAddr(sf, getSegAddrInContainer(ent2), "e2m0") + 65536,
        getSegAddr(sf, getSegAddrInContainer(ent3), "e3m0"));
    Assert.assertEquals(
        getSegAddr(sf, getSegAddrInContainer(ent2), "e2m0") + 2,
        getSegAddr(sf, getSegAddrInContainer(ent4), "e4m0"));

    root.getChildren().clear();
    ICachedMNode ent5 = nodeFactory.createDeviceMNode(root, "ent5").getAsMNode();
    root.addChild(ent5);
    while (ent5.getChildren().size() < 19) {
      ent5.addChild(
          getMeasurementNode(
              ent5,
              "e5mk" + ent5.getChildren().size(),
              "e5malaikkkkks" + ent5.getChildren().size()));
    }

    writeMNodeInTest(sf, root);
    writeMNodeInTest(sf, ent5);

    ent5.getChildren().clear();
    ent5.addChild(
        getMeasurementNode(
            ent5,
            "e5extm",
            "e5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5"
                + "malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkks"));
    writeMNodeInTest(sf, ent5);
    Assert.assertEquals(20, getSegment(sf, getSegAddrInContainer(ent5)).getAllRecords().size());
    Assert.assertEquals(
        "e5extm",
        sf.getChildNode(
                ent5,
                "e5malaikkkkkse5malaikkkkkse5malaikkkkkse5ma"
                    + "laikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkkse5malaikkkkks")
            .getName());

    ent5.getChildren().clear();
    addNodeToUpdateBuffer(ent5, getMeasurementNode(ent5, "e5extm", null));
    writeMNodeInTest(sf, ent5);

    Assert.assertEquals(null, sf.getChildNode(ent5, "e5extm").getAsMeasurementMNode().getAlias());

    sf.close();
  }

  @Test
  public void bitwiseTest() {
    long initGlbAdr = 1099780063232L;
    int pageIndex = SchemaFile.getPageIndex(initGlbAdr);

    int bs = 1;
    while (bs <= 32) {
      long highBits = 0xffffffff00000000L & ((0xffffffffL & pageIndex) << 1);
      pageIndex <<= 1;
      pageIndex |= highBits >>> 32;
      bs++;
      Assert.assertEquals(
          pageIndex, SchemaFile.getPageIndex(SchemaFile.getGlobalIndex(pageIndex, (short) 0)));
    }

    short segIdx = SchemaFile.getSegIndex(initGlbAdr);
    while (initGlbAdr < 1099980063232L) {
      Assert.assertEquals(initGlbAdr, SchemaFile.getGlobalIndex(pageIndex, segIdx));
      initGlbAdr += 0x80000000L;
      pageIndex = SchemaFile.getPageIndex(initGlbAdr);
      segIdx = SchemaFile.getSegIndex(initGlbAdr);
    }
  }

  // region B+ Tree Segment SchemaFile Test

  @Test
  public void basicTest() throws IOException, MetadataException {
    SchemaFileConfig.INTERNAL_SPLIT_VALVE = 16000;
    int i = 10000;
    ICachedMNode databaseNode = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot");
    Set<String> checkSet = new HashSet<>();
    // write with empty entitiy
    while (i >= 0) {
      String name = Integer.toString(i);
      if (i < 10) {
        name = "00" + name;
      } else if (i < 100) {
        name = "0" + name;
      }
      ICachedMNode aMeas = getMeasurementNode(databaseNode, "s_" + name, null);
      checkSet.add(aMeas.getName());
      databaseNode.addChild(aMeas);
      i--;
    }

    Iterator<ICachedMNode> orderedTree = getTreeBFT(databaseNode);
    ISchemaFile sf = SchemaFile.initSchemaFile(databaseNode.getName(), TEST_SCHEMA_REGION_ID);
    writeMNodeInTest(sf, databaseNode);

    Iterator<ICachedMNode> res = sf.getChildren(databaseNode);
    while (res.hasNext()) {
      checkSet.remove(res.next().getName());
    }
    Assert.assertTrue(checkSet.isEmpty());
    sf.close();
    SchemaFileConfig.INTERNAL_SPLIT_VALVE = 0;
  }

  @Test
  public void basicSplitTest() throws MetadataException, IOException {
    SchemaFileConfig.INTERNAL_SPLIT_VALVE = 16230;
    SchemaFileConfig.DETAIL_SKETCH = true;
    int i = 999;
    ICachedMNode databaseNode = nodeFactory.createDatabaseDeviceMNode(null, "sgRoot");
    Set<String> checkSet = new HashSet<>();
    // write with empty entitiy
    while (i >= 0) {
      String name = Integer.toString(i);
      if (i < 10) {
        name = "00" + name;
      } else if (i < 100) {
        name = "0" + name;
      }
      ICachedMNode aMeas = getMeasurementNode(databaseNode, "s_" + name, null);
      checkSet.add(aMeas.getName());
      databaseNode.addChild(aMeas);
      i--;
    }

    ISchemaFile sf = SchemaFile.initSchemaFile(databaseNode.getName(), TEST_SCHEMA_REGION_ID);
    writeMNodeInTest(sf, databaseNode);

    Iterator<ICachedMNode> res = sf.getChildren(databaseNode);

    while (res.hasNext()) {
      checkSet.remove(res.next().getName());
    }
    Assert.assertTrue(checkSet.isEmpty());

    databaseNode.getChildren().clear();

    for (int j = 50; j >= 0; j--) {
      String name = Integer.toString(j);
      if (j < 10) {
        name = "00" + name;
      } else if (j < 100) {
        name = "0" + name;
      }
      ICachedMNode aMeas = nodeFactory.createInternalMNode(databaseNode, "d_" + name);
      databaseNode.addChild(aMeas);
    }

    for (int j = 560; j >= 0; j--) {
      String name = Integer.toString(j);
      if (j < 10) {
        name = "00" + name;
      } else if (j < 100) {
        name = "0" + name;
      }
      ICachedMNode aMeas = nodeFactory.createInternalMNode(databaseNode, "dd2_" + name);
      checkSet.add(aMeas.getName());
      databaseNode.getChildren().get("d_010").addChild(aMeas);
    }

    ICachedMNode d010 = databaseNode.getChildren().get("d_010");
    MNodeUtils.setToEntity(d010);
    ICachedMNode ano = getMeasurementNode(d010, "splitover", "aliaslasialsai");

    d010.addChild(ano);
    databaseNode.addChild(d010);

    writeMNodeInTest(sf, databaseNode);
    writeMNodeInTest(sf, databaseNode.getChildren().get("d_010"));

    ano.getAsMeasurementMNode().setAlias("aliaslasialsaialiaslasialsai");
    d010.getChildren().clear();
    d010.addChild(ano);

    moveToUpdateBuffer(d010, "splitover");
    writeMNodeInTest(sf, d010);

    int d010cs = 0;
    Iterator<ICachedMNode> res2 = sf.getChildren(d010);
    while (res2.hasNext()) {
      checkSet.add(res2.next().getName());
      d010cs++;
    }

    sf.close();

    ISchemaFile sf2 = SchemaFile.loadSchemaFile("sgRoot", TEST_SCHEMA_REGION_ID);
    res2 = sf2.getChildren(d010);
    while (res2.hasNext()) {
      checkSet.remove(res2.next().getName());
      d010cs--;
    }

    Assert.assertEquals(
        "aliaslasialsaialiaslasialsai",
        sf2.getChildNode(d010, "splitover").getAsMeasurementMNode().getAlias());

    Assert.assertEquals(
        "splitover", sf2.getChildNode(d010, "aliaslasialsaialiaslasialsai").getName());

    Assert.assertEquals(0, d010cs);
    Assert.assertTrue(checkSet.isEmpty());
    sf2.close();
    SchemaFileConfig.INTERNAL_SPLIT_VALVE = 0;
  }

  // endregion

  // region Quick Print

  private void printSF(ISchemaFile file) throws IOException, MetadataException {
    ((SchemaFile) file).inspect();
  }

  public static void print(Object o) {
    System.out.println(o.toString());
  }

  // endregion

  // region Schema File Shortcut
  private static WrappedSegment getSegment(ISchemaFile sf, long address) {
    try {
      return ((SchemaFile) sf)
          .getPageOnTest(SchemaFile.getPageIndex(address))
          .getSegmentOnTest(SchemaFile.getSegIndex(address));
    } catch (MetadataException | IOException e) {
      e.printStackTrace();
      return null;
    }
  }

  private static long getSegAddr(ISchemaFile sf, long curAddr, String key) {
    try {
      return ((SchemaFile) sf).getTargetSegmentOnTest(curAddr, key);
    } catch (MetadataException | IOException e) {
      e.printStackTrace();
      return -1L;
    }
  }

  // endregion

  // region ICacheMNode Shortcut

  private ICachedMNode supplyMeasurement(ICachedMNode par, String name) {
    return getMeasurementNode(par, name, name + "_als");
  }

  private ICachedMNode supplyInternal(ICachedMNode par, String name) {
    return nodeFactory.createInternalMNode(par, name);
  }

  private ICachedMNode supplyEntity(ICachedMNode par, String name) {
    return nodeFactory.createDeviceMNode(par, name).getAsMNode();
  }

  private ICachedMNode fillChildren(
      ICachedMNode par,
      int number,
      String prefix,
      BiFunction<ICachedMNode, String, ICachedMNode> nodeFactory) {
    String childName;
    ICachedMNode lastChild = null;
    for (int i = 0; i < number; i++) {
      childName = prefix + "_" + i;
      lastChild = nodeFactory.apply(par, childName);
      par.addChild(lastChild);
    }
    return lastChild;
  }

  // open for package
  static void addMeasurementChild(ICachedMNode par, String mid) {
    par.addChild(getMeasurementNode(par, mid, mid + "alias"));
  }

  static IMeasurementSchema getSchema(String id) {
    return new MeasurementSchema(id, TSDataType.FLOAT);
  }

  private ICachedMNode getNode(ICachedMNode root, String path) throws MetadataException {
    String[] pathNodes = PathUtils.splitPathToDetachedNodes(path);
    ICachedMNode cur = root;
    for (String node : pathNodes) {
      if (!node.equals("root")) {
        cur = cur.getChild(node);
      }
    }
    return cur;
  }

  static ICachedMNode getInternalWithSegAddr(ICachedMNode par, String name, long segAddr) {
    ICachedMNode node = nodeFactory.createDeviceMNode(par, name).getAsMNode();
    ICachedMNodeContainer.getCachedMNodeContainer(node).setSegmentAddress(segAddr);
    return node;
  }

  static ICachedMNode getMeasurementNode(ICachedMNode par, String name, String alias) {
    IMeasurementSchema schema = new MeasurementSchema(name, TSDataType.FLOAT);
    return nodeFactory
        .createMeasurementMNode(par.getAsDeviceMNode(), name, schema, alias)
        .getAsMNode();
  }

  static void addNodeToUpdateBuffer(ICachedMNode par, ICachedMNode child) {
    ICachedMNodeContainer.getCachedMNodeContainer(par).remove(child.getName());
    ICachedMNodeContainer.getCachedMNodeContainer(par).appendMNode(child);
    ICachedMNodeContainer.getCachedMNodeContainer(par).transferAllBufferReceivingToFlushing();
    ICachedMNodeContainer.getCachedMNodeContainer(par)
        .moveMNodeFromNewChildBufferToCache(child.getName());
    ICachedMNodeContainer.getCachedMNodeContainer(par).updateMNode(child.getName());
  }

  static void moveToUpdateBuffer(ICachedMNode par, String childName) {
    ICachedMNodeContainer.getCachedMNodeContainer(par).appendMNode(par.getChild(childName));
    ICachedMNodeContainer.getCachedMNodeContainer(par).transferAllBufferReceivingToFlushing();
    ICachedMNodeContainer.getCachedMNodeContainer(par)
        .moveMNodeFromNewChildBufferToCache(childName);
    ICachedMNodeContainer.getCachedMNodeContainer(par).updateMNode(childName);
  }

  static void moveAllToUpdate(ICachedMNode par) {
    List<String> childNames =
        par.getChildren().values().stream().map(IMNode::getName).collect(Collectors.toList());
    for (String name : childNames) {
      ICachedMNodeContainer.getCachedMNodeContainer(par).moveMNodeFromNewChildBufferToCache(name);
      ICachedMNodeContainer.getCachedMNodeContainer(par).updateMNode(name);
    }
  }

  static void moveAllToBuffer(ICachedMNode par) {
    List<String> childNames =
        par.getChildren().values().stream().map(IMNode::getName).collect(Collectors.toList());
    for (String name : childNames) {
      ICachedMNodeContainer.getCachedMNodeContainer(par).moveMNodeFromNewChildBufferToCache(name);
    }
  }

  static long getSegAddrInContainer(ICachedMNode par) {
    return ICachedMNodeContainer.getCachedMNodeContainer(par).getSegmentAddress();
  }

  // endregion

  // region Tree Constructor

  static ICachedMNode virtualTriangleMTree(int size, String databasePath) throws MetadataException {
    String[] databasePathNodes = PathUtils.splitPathToDetachedNodes(databasePath);
    ICachedMNode upperNode = null;
    for (String name : databasePathNodes) {
      upperNode = nodeFactory.createInternalMNode(upperNode, name);
    }
    ICachedMNode internalNode = nodeFactory.createDatabaseDeviceMNode(upperNode, "vRoot1");

    for (int idx = 0; idx < size; idx++) {
      String measurementId = "mid" + idx;
      IMeasurementSchema schema = new MeasurementSchema(measurementId, TSDataType.FLOAT);
      IMeasurementMNode<ICachedMNode> mNode =
          nodeFactory.createMeasurementMNode(
              internalNode.getAsDeviceMNode(), measurementId, schema, measurementId + "als");
      internalNode.addChild(mNode.getAsMNode());
    }

    ICachedMNode curNode = internalNode;
    for (int idx = 0; idx < size; idx++) {
      String nodeName = "int" + idx;
      ICachedMNode newNode = nodeFactory.createDeviceMNode(curNode, nodeName).getAsMNode();
      curNode.addChild(newNode);
      curNode = newNode;
    }

    for (int idx = 0; idx < 1000; idx++) {
      IMeasurementSchema schema = new MeasurementSchema("finalM" + idx, TSDataType.FLOAT);
      IMeasurementMNode<ICachedMNode> mNode =
          nodeFactory.createMeasurementMNode(
              internalNode.getAsDeviceMNode(), "finalM" + idx, schema, "finalals" + idx);
      curNode.addChild(mNode.getAsMNode());
    }
    IMeasurementSchema schema = new MeasurementSchema("finalM", TSDataType.FLOAT);
    IMeasurementMNode<ICachedMNode> mNode =
        nodeFactory.createMeasurementMNode(
            internalNode.getAsDeviceMNode(), "finalM", schema, "finalals");
    curNode.addChild(mNode.getAsMNode());
    upperNode.addChild(internalNode);
    return internalNode;
  }

  static ICachedMNode getFlatTree(int flatSize, String id) {
    ICachedMNode root = nodeFactory.createInternalMNode(null, "root");
    ICachedMNode test = nodeFactory.createInternalMNode(root, "test");
    ICachedMNode internalNode = nodeFactory.createDatabaseDeviceMNode(null, "vRoot1");

    for (int idx = 0; idx < flatSize; idx++) {
      String measurementId = id + idx;
      IMeasurementSchema schema = new MeasurementSchema(measurementId, TSDataType.FLOAT);
      IMeasurementMNode<ICachedMNode> mNode =
          nodeFactory.createMeasurementMNode(
              internalNode.getAsDeviceMNode(), measurementId, schema, measurementId + "als");
      internalNode.addChild(mNode.getAsMNode());
    }

    test.addChild(internalNode);
    return internalNode;
  }

  static ICachedMNode getVerticalTree(int height, String id) {
    ICachedMNode trueRoot = nodeFactory.createInternalMNode(null, "root");
    trueRoot.addChild(nodeFactory.createInternalMNode(trueRoot, "sgvt"));
    ICachedMNode root = nodeFactory.createDatabaseDeviceMNode(null, "vt");
    int cnt = 0;
    ICachedMNode cur = root;
    while (cnt < height) {
      cur.addChild(nodeFactory.createDeviceMNode(cur, id + "_" + cnt).getAsMNode());
      cur = cur.getChild(id + "_" + cnt);
      cnt++;
    }
    trueRoot.getChild("sgvt").addChild(root);
    return root;
  }

  static Iterator<ICachedMNode> getTreeBFT(ICachedMNode root) {
    return new Iterator<ICachedMNode>() {
      final Queue<ICachedMNode> queue = new LinkedList<>();

      {
        this.queue.add(root);
      }

      @Override
      public boolean hasNext() {
        return queue.size() > 0;
      }

      @Override
      public ICachedMNode next() {
        ICachedMNode curNode = queue.poll();
        if (!curNode.isMeasurement() && curNode.getChildren().size() > 0) {
          for (ICachedMNode child : curNode.getChildren().values()) {
            queue.add(child);
          }
        }
        return curNode;
      }
    };
  }

  // endregion

}
