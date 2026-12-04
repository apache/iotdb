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

package org.apache.iotdb.relational.it.db.it;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.it.env.MultiEnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTableManualBasic;
import org.apache.iotdb.itbase.env.BaseEnv;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTableManualBasic.class})
public class IoTDBLoadStorageTsFileWithCompactionIT {

  private static final String DATABASE = "load_storage_db";
  private static final String TREE_DATABASE = "root.other";
  private static final String TABLE = "t1";
  private static final long COMPACTION_WAIT_SECONDS = 60L;
  private static final long FLUSH_WAIT_SECONDS = 60L;
  private static final String TABLE_MODEL_PROPERTY = "isTableModel";

  private static BaseEnv producerEnv;
  private static BaseEnv loaderEnv;

  @BeforeClass
  public static void setUp() {
    MultiEnvFactory.createEnv(2);
    producerEnv = MultiEnvFactory.getEnv(0);
    loaderEnv = MultiEnvFactory.getEnv(1);

    configure(producerEnv, false);
    configure(loaderEnv, true);

    producerEnv.initClusterEnvironment(1, 1);
    loaderEnv.initClusterEnvironment(1, 1);
  }

  private static void configure(final BaseEnv env, final boolean enableCompaction) {
    env.getConfig()
        .getCommonConfig()
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        // The test starts one DataNode per cluster. Override the replication factors selected by
        // the CI cluster mode (HighPerformanceMode uses three schema replicas) so that the
        // database can be created with a single DataNode.
        .setSchemaReplicationFactor(1)
        .setDataReplicationFactor(1)
        .setEnforceStrongPassword(false)
        .setEnableSeqSpaceCompaction(enableCompaction)
        .setEnableUnseqSpaceCompaction(enableCompaction)
        .setEnableCrossSpaceCompaction(enableCompaction)
        .setInnerCompactionCandidateFileNum(2);
    // Make the test deterministic: the producer creates two files with compaction disabled,
    // then enables it and waits for the scheduler to merge them.
    env.getConfig().getDataNodeConfig().setCompactionScheduleInterval(1000);
  }

  @AfterClass
  public static void tearDown() {
    if (loaderEnv != null) {
      loaderEnv.cleanClusterEnvironment();
    }
    if (producerEnv != null) {
      producerEnv.cleanClusterEnvironment();
    }
  }

  @Test
  public void testLoadStorageTsFileAfterCompaction() throws Exception {
    final Path tempDir = Files.createTempDirectory("load-storage-tsfile");
    try {
      final long fileCountBeforeCompaction = createTableFilesOnProducer();
      Assert.assertTrue(
          "The producer should create two TsFiles before compaction, but got "
              + fileCountBeforeCompaction,
          fileCountBeforeCompaction >= 2);
      assertAllTsFilesHaveTableSchema(producerEnv);

      enableSeqSpaceCompaction(producerEnv);
      Awaitility.await()
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .atMost(COMPACTION_WAIT_SECONDS, TimeUnit.SECONDS)
          .until(() -> countTsFiles(producerEnv) == 1);

      final Path sourceTsFile = findSingleTsFile(producerEnv);
      assertTableSchemaRegistered(sourceTsFile);

      final Path copiedTsFile = tempDir.resolve(sourceTsFile.getFileName().toString());
      Files.copy(sourceTsFile, copiedTsFile, StandardCopyOption.REPLACE_EXISTING);

      loadIntoReceiver(copiedTsFile);
      assertLoadedRowCount(2);
    } finally {
      deleteRecursively(tempDir);
    }
  }

  private static long createTableFilesOnProducer() throws Exception {
    try (final Connection connection = producerEnv.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
      statement.execute("USE " + DATABASE);
      statement.execute(
          "CREATE TABLE IF NOT EXISTS " + TABLE + " (tag1 STRING TAG, s1 INT32 FIELD)");

      // Use the same tag and timestamps near the current time so that both files belong to the
      // same data region; otherwise each file is compacted independently.
      final long baseTime = System.currentTimeMillis();
      for (int i = 0; i < 2; i++) {
        statement.execute(
            String.format(
                "INSERT INTO %s(time, tag1, s1) VALUES (%d, 'tag', %d)", TABLE, baseTime + i, i));
        statement.execute("FLUSH");
      }
    }

    createTreeModelFileOnProducer();

    Awaitility.await()
        .pollInterval(200, TimeUnit.MILLISECONDS)
        .atMost(COMPACTION_WAIT_SECONDS, TimeUnit.SECONDS)
        .until(() -> countTsFiles(producerEnv) >= 2);
    return countTsFiles(producerEnv);
  }

  /**
   * Creates a second database of the other data model on the producer and flushes a TsFile for it.
   *
   * <p>This file carries no table schema, so it is harmless only because {@link
   * #listDatabaseTsFiles} scopes the scan to {@link #DATABASE}. Regressing the helpers back to a
   * scan of the whole DataNode data directory would include this file, make {@link
   * #assertAllTsFilesHaveTableSchema} fail on it and keep {@link #countTsFiles} from ever reaching
   * the expected count.
   */
  private static void createTreeModelFileOnProducer() throws Exception {
    try (final Connection connection = producerEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + TREE_DATABASE);
      statement.execute("INSERT INTO " + TREE_DATABASE + ".d1(time, s1) VALUES (1, 1)");
      statement.execute("FLUSH");
    }
    // The file has to be on disk before the table-model assertions run, otherwise a regression to
    // a whole-data-directory scan would not be caught.
    Awaitility.await()
        .pollInterval(200, TimeUnit.MILLISECONDS)
        .atMost(FLUSH_WAIT_SECONDS, TimeUnit.SECONDS)
        .until(() -> countTsFiles(producerEnv, TREE_DATABASE) >= 1);
  }

  private static void enableSeqSpaceCompaction(final BaseEnv env) throws Exception {
    try (final Connection connection = env.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      statement.execute("SET CONFIGURATION enable_seq_space_compaction='true'");
    }
  }

  private static void loadIntoReceiver(final Path tsFile) throws Exception {
    try (final Connection connection = loaderEnv.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
      statement.execute("USE " + DATABASE);
      statement.execute(
          "CREATE TABLE IF NOT EXISTS " + TABLE + " (tag1 STRING TAG, s1 INT32 FIELD)");
      statement.execute(String.format("LOAD '%s'", tsFile.toAbsolutePath()));
    }
  }

  private static void assertLoadedRowCount(final long expected) throws Exception {
    try (final Connection connection = loaderEnv.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      try (final ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM " + TABLE)) {
        Assert.assertTrue("LOAD result set is empty", resultSet.next());
        Assert.assertEquals(expected, resultSet.getLong(1));
      }
    }
  }

  private static void assertTableSchemaRegistered(final Path tsFile) throws IOException {
    try (final TsFileSequenceReader reader =
        new TsFileSequenceReader(tsFile.toAbsolutePath().toString())) {
      final Map<String, TableSchema> tableSchemaMap = reader.getTableSchemaMap();
      Assert.assertNotNull("TsFile " + tsFile + " has no table schema map", tableSchemaMap);
      Assert.assertTrue(
          "TsFile " + tsFile + " has no schema entry for table " + TABLE + ": " + tableSchemaMap,
          tableSchemaMap.containsKey(TABLE));
      Assert.assertFalse(
          "The storage path must not synthesize a TIME column: " + tsFile,
          tableSchemaMap.get(TABLE).getColumnTypes().contains(ColumnCategory.TIME));
      Assert.assertTrue(
          "A table-model TsFile must carry the "
              + TABLE_MODEL_PROPERTY
              + " property, but "
              + tsFile
              + " does not",
          reader.readFileMetadata().getTsFileProperties().containsKey(TABLE_MODEL_PROPERTY));
    }
  }

  private static void assertAllTsFilesHaveTableSchema(final BaseEnv env) throws IOException {
    final List<Path> tsFiles = listDatabaseTsFiles(env, DATABASE);
    Assert.assertFalse("No TsFile was produced for database " + DATABASE, tsFiles.isEmpty());
    for (final Path tsFile : tsFiles) {
      assertTableSchemaRegistered(tsFile);
    }
  }

  private static long countTsFiles(final BaseEnv env) throws IOException {
    return countTsFiles(env, DATABASE);
  }

  private static long countTsFiles(final BaseEnv env, final String database) throws IOException {
    return listDatabaseTsFiles(env, database).size();
  }

  private static Path findSingleTsFile(final BaseEnv env) throws IOException {
    final List<Path> tsFiles = listDatabaseTsFiles(env, DATABASE);
    Assert.assertEquals(
        "Expected exactly one compacted TsFile, but got " + tsFiles, 1, tsFiles.size());
    return tsFiles.get(0);
  }

  /**
   * Lists the TsFiles of the given database.
   *
   * <p>The DataNode data directory is shared by every database of the node, including the internal
   * ones that store system records. Those databases are tree-model databases whose TsFiles
   * legitimately carry no table schema at all, so scanning the whole data directory would mix
   * unrelated TsFiles into the table-schema assertions of this test.
   *
   * <p>The listing must also tolerate files that disappear while it runs: the compaction assertions
   * poll this directory exactly while compaction is deleting the source TsFiles and their {@code
   * .resource} sidecars, and a lazily walked entry that is gone by the time it is stat'ed would
   * abort the poll with a {@link NoSuchFileException}.
   */
  private static List<Path> listDatabaseTsFiles(final BaseEnv env, final String database)
      throws IOException {
    final Path dataPath = Paths.get(env.getDataNodeWrapper(0).getDataPath());
    final List<Path> tsFiles = new ArrayList<>();
    for (final String folder :
        new String[] {IoTDBConstant.SEQUENCE_FOLDER_NAME, IoTDBConstant.UNSEQUENCE_FOLDER_NAME}) {
      final Path databaseDir = dataPath.resolve(folder).resolve(database);
      if (!Files.isDirectory(databaseDir)) {
        continue;
      }
      Files.walkFileTree(
          databaseDir,
          new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(final Path file, final BasicFileAttributes attrs) {
              if (file.getFileName().toString().endsWith(TsFileConstant.TSFILE_SUFFIX)) {
                tsFiles.add(file);
              }
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(final Path file, final IOException exception)
                throws IOException {
              // The entry was listed but deleted by the concurrent compaction before it was
              // stat'ed.
              if (exception instanceof NoSuchFileException) {
                return FileVisitResult.CONTINUE;
              }
              throw exception;
            }
          });
    }
    return tsFiles;
  }

  private static void deleteRecursively(final Path path) throws IOException {
    if (!Files.exists(path)) {
      return;
    }
    try (final Stream<Path> paths = Files.walk(path)) {
      paths
          .sorted((left, right) -> right.getNameCount() - left.getNameCount())
          .forEach(
              current -> {
                try {
                  Files.deleteIfExists(current);
                } catch (final IOException e) {
                  throw new RuntimeException(e);
                }
              });
    }
  }
}
