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

package org.apache.iotdb.relational.it.query.recent;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.iotdb.db.it.utils.TestUtils.drainResultSet;
import static org.apache.iotdb.db.it.utils.TestUtils.tableAssertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
// Keep TsFile read and corruption cases in one class-scoped cluster lifecycle.
public class IoTDBReadTsFileTableFunctionIT {
  private static final String DATABASE_NAME = "test_read_tsfile";
  private static final String CORRUPTED_DATABASE_NAME = "test_corrupted_read_tsfile";
  private static final String READ_TSFILE_USER = "read_tsfile_user";
  private static final String SYSTEM_USER = "read_tsfile_system_user";
  private static final String SECURITY_USER = "read_tsfile_security_user";
  private static final String READ_TSFILE_PASSWORD = "ReadTsFile!2026";
  private static final String PATH_NOT_ALLOWED_MESSAGE =
      "is not in any directory configured by read_tsfile_allowed_dirs";

  private static File allowedRoot;
  private static File tmpDir;
  private static File corruptedTmpDir;

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    allowedRoot = Files.createTempDirectory("read-tsfile-allowed").toFile();
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE_NAME);
      statement.execute("CREATE DATABASE " + CORRUPTED_DATABASE_NAME);
      statement.execute("CREATE USER " + READ_TSFILE_USER + " '" + READ_TSFILE_PASSWORD + "'");
      statement.execute("CREATE USER " + SYSTEM_USER + " '" + READ_TSFILE_PASSWORD + "'");
      statement.execute("GRANT SYSTEM TO USER " + SYSTEM_USER);
      statement.execute("CREATE USER " + SECURITY_USER + " '" + READ_TSFILE_PASSWORD + "'");
      statement.execute("GRANT SECURITY TO USER " + SECURITY_USER);
      setReadTsFileAllowedDirs(statement, toSqlPath(allowedRoot));
    }
  }

  @Before
  public void setUpBeforeTest() throws IOException {
    tmpDir = Files.createTempDirectory(allowedRoot.toPath(), "read-tsfile").toFile();
    corruptedTmpDir = Files.createTempDirectory(allowedRoot.toPath(), "corrupt-tsfile").toFile();
  }

  @After
  public void tearDownAfterTest() {
    deleteTmpDir(tmpDir);
    deleteTmpDir(corruptedTmpDir);
  }

  @AfterClass
  public static void tearDown() {
    try {
      try (Connection connection = EnvFactory.getEnv().getTableConnection();
          Statement statement = connection.createStatement()) {
        statement.execute("DROP USER " + READ_TSFILE_USER);
        statement.execute("DROP USER " + SYSTEM_USER);
        statement.execute("DROP USER " + SECURITY_USER);
      } catch (SQLException ignored) {
        // The environment is discarded below; do not leak a cleanup failure into test teardown.
      }
    } finally {
      deleteTmpDir(allowedRoot);
      EnvFactory.getEnv().cleanClusterEnvironment();
    }
  }

  @Test
  public void testReadSingleTsFile() throws Exception {
    File tsFile = new File(tmpDir, "single.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
      generateTable(writer, "table2", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }

    String[] expectedHeader = new String[] {"time", "tag1", "tag2", "s1", "s2"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,tag2_1,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_1,tag2_1,2,2,",
          "1970-01-01T00:00:00.001Z,tag1_2,tag2_2,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_2,tag2_2,2,2,",
        };
    tableResultSetEqualTest(
        "SELECT time, tag1, tag2, s1, s2 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') ORDER BY tag1, tag2, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testReadTsFileWithNoMatchedDevice() throws Exception {
    File tsFile = new File(tmpDir, "empty-device.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }

    tableResultSetEqualTest(
        "SELECT time, tag1, tag2, s1, s2 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') WHERE tag1 = 'not_exists'",
        new String[] {"time", "tag1", "tag2", "s1", "s2"},
        new String[] {},
        DATABASE_NAME);
  }

  @Test
  public void testReadTsFileWithTagFilterAndProjectionPruning() throws Exception {
    // Reproduces a bug where projection pruning removes tag columns from the scan node's
    // assignments, and the subsequent device filter construction rebuilds tag indices from the
    // pruned list, causing tag index misalignment in ExternalTsFileDeviceFilterVisitor.
    // The TsFile has tag columns [tag1, tag2]. When SELECT projects only time and s1 (omitting
    // both tag columns), the old code would assign tag2 an index of 0 instead of 1, and
    // deviceID.segment(1) would read tag1 instead of tag2.
    File tsFile = new File(tmpDir, "tag-projection-pruning.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }

    // tag2 = 'tag2_1' should match only the device whose tag2 is tag2_1
    // Before fix: read deviceID.segment(1)=tag1 instead of tag2, so this actually evaluated
    // tag1 = 'tag2_1' and returned empty
    tableResultSetEqualTest(
        "SELECT time, s1 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') WHERE tag2 = 'tag2_1' ORDER BY time",
        new String[] {"time", "s1"},
        new String[] {
          "1970-01-01T00:00:00.001Z,1,", "1970-01-01T00:00:00.002Z,2,",
        },
        DATABASE_NAME);

    // tag2 = 'tag1_1' should match nothing: no device has tag2 = tag1_1
    // Before fix: read deviceID.segment(1)=tag1, so this actually evaluated tag1 = 'tag1_1'
    // and returned 2 rows (the device with tag1_1)
    tableResultSetEqualTest(
        "SELECT time, s1 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') WHERE tag2 = 'tag1_1'",
        new String[] {"time", "s1"},
        new String[] {},
        DATABASE_NAME);

    // External files use scalar schema filters even when the tuple covers every TAG.
    tableResultSetEqualTest(
        "SELECT s1 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') WHERE (tag2,tag1) IN "
            + "(('tag2_1','tag1_1'),('tag2_2','tag1_1'),('tag2_1','tag1_2')) ORDER BY time",
        new String[] {"s1"},
        new String[] {"1,", "2,"},
        DATABASE_NAME);

    // Verify: select tag2 as well to confirm correct matching
    tableResultSetEqualTest(
        "SELECT time, tag2, s1 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') WHERE tag2 = 'tag2_2' ORDER BY time",
        new String[] {"time", "tag2", "s1"},
        new String[] {
          "1970-01-01T00:00:00.001Z,tag2_2,1,", "1970-01-01T00:00:00.002Z,tag2_2,2,",
        },
        DATABASE_NAME);
  }

  @Test
  public void testReadTsFileAggregationWithNoMatchedDevice() throws Exception {
    File tsFile = new File(tmpDir, "empty-device-aggregation.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }

    tableResultSetEqualTest(
        "SELECT count(*) AS count_star, count(s1) AS count_s1, sum(s1) AS sum_s1"
            + " FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile)
            + "', TABLE_NAME => 'table1') WHERE tag1 = 'not_exists'",
        new String[] {"count_star", "count_s1", "sum_s1"},
        new String[] {"0,0,null,"},
        DATABASE_NAME);
  }

  @Test
  public void testReadTsFileGroupedAggregationAcrossDevices() throws Exception {
    File tsFile1 = new File(tmpDir, "grouped-aggregation-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }
    File tsFile2 = new File(tmpDir, "grouped-aggregation-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 3, 4);
    }

    tableResultSetEqualTest(
        "SELECT tag1, count(s1) AS count_s1, sum(s1) AS sum_s1"
            + " FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1') GROUP BY tag1 ORDER BY tag1",
        new String[] {"tag1", "count_s1", "sum_s1"},
        new String[] {"tag1_1,4,10.0,", "tag1_2,4,10.0,"},
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithDeviceFilter() throws Exception {
    File tsFile1 = new File(tmpDir, "multi-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }
    File tsFile2 = new File(tmpDir, "multi-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 3, 4);
    }

    String[] expectedHeader = new String[] {"time", "tag1", "tag2", "s1", "s2"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,tag2_1,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_1,tag2_1,2,2,",
          "1970-01-01T00:00:00.003Z,tag1_1,tag2_1,3,3,",
          "1970-01-01T00:00:00.004Z,tag1_1,tag2_1,4,4,",
        };
    tableResultSetEqualTest(
        "SELECT time, tag1, tag2, s1, s2 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1') WHERE tag1 = 'tag1_1' ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithSchemaMerge() throws Exception {
    File tsFile1 = new File(tmpDir, "schema-merge-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }
    File tsFile2 = new File(tmpDir, "schema-merge-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1", "s2"), 3, 4);
    }

    String[] expectedHeader = new String[] {"time", "tag1", "s1", "s2"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,1,null,",
          "1970-01-01T00:00:00.002Z,tag1_1,2,null,",
          "1970-01-01T00:00:00.003Z,tag1_1,3,3,",
          "1970-01-01T00:00:00.004Z,tag1_1,4,4,",
          "1970-01-01T00:00:00.001Z,tag1_2,1,null,",
          "1970-01-01T00:00:00.002Z,tag1_2,2,null,",
          "1970-01-01T00:00:00.003Z,tag1_2,3,3,",
          "1970-01-01T00:00:00.004Z,tag1_2,4,4,",
        };
    tableResultSetEqualTest(
        "SELECT time, tag1, s1, s2 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1') ORDER BY tag1, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testTimeJoinReadTsFileWithSameTableNameFromDifferentTsFiles() throws Exception {
    File leftTsFile = new File(tmpDir, "time-join-left.tsfile");
    try (TsFileWriter writer = new TsFileWriter(leftTsFile)) {
      generateTable(writer, "table1", Arrays.asList("left_tag"), Arrays.asList("left_value"), 1, 3);
    }
    File rightTsFile = new File(tmpDir, "time-join-right.tsfile");
    try (TsFileWriter writer = new TsFileWriter(rightTsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("right_tag"), Arrays.asList("right_value"), 2, 4);
    }

    String[] expectedHeader =
        new String[] {"time", "left_tag", "left_value", "right_tag", "right_value"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.002Z,left_tag_1,2,right_tag_1,2,",
          "1970-01-01T00:00:00.002Z,left_tag_1,2,right_tag_2,2,",
          "1970-01-01T00:00:00.002Z,left_tag_2,2,right_tag_1,2,",
          "1970-01-01T00:00:00.002Z,left_tag_2,2,right_tag_2,2,",
          "1970-01-01T00:00:00.003Z,left_tag_1,3,right_tag_1,3,",
          "1970-01-01T00:00:00.003Z,left_tag_1,3,right_tag_2,3,",
          "1970-01-01T00:00:00.003Z,left_tag_2,3,right_tag_1,3,",
          "1970-01-01T00:00:00.003Z,left_tag_2,3,right_tag_2,3,",
        };
    tableResultSetEqualTest(
        "SELECT l.time, l.left_tag, l.left_value, r.right_tag, r.right_value"
            + " FROM read_tsfile(PATHS => '"
            + toSqlPath(leftTsFile)
            + "', TABLE_NAME => 'table1') l"
            + " JOIN read_tsfile(PATHS => '"
            + toSqlPath(rightTsFile)
            + "', TABLE_NAME => 'table1') r ON l.time = r.time"
            + " ORDER BY l.time, l.left_tag, r.right_tag",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithTagSchemaMerge() throws Exception {
    File tsFile1 = new File(tmpDir, "tag-schema-merge-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }
    File tsFile2 = new File(tmpDir, "tag-schema-merge-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      generateTable(writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1"), 3, 4);
    }

    String[] expectedHeader = new String[] {"time", "tag1", "tag2", "s1"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,null,1,",
          "1970-01-01T00:00:00.002Z,tag1_1,null,2,",
          "1970-01-01T00:00:00.003Z,tag1_1,tag2_1,3,",
          "1970-01-01T00:00:00.004Z,tag1_1,tag2_1,4,",
          "1970-01-01T00:00:00.001Z,tag1_2,null,1,",
          "1970-01-01T00:00:00.002Z,tag1_2,null,2,",
          "1970-01-01T00:00:00.003Z,tag1_2,tag2_2,3,",
          "1970-01-01T00:00:00.004Z,tag1_2,tag2_2,4,",
        };
    tableResultSetEqualTest(
        "SELECT time, tag1, tag2, s1 FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1') ORDER BY tag1, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithConflictingFieldType() throws Exception {
    File tsFile1 = new File(tmpDir, "conflict-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }
    File tsFile2 = new File(tmpDir, "conflict-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), TSDataType.DOUBLE, 3, 4);
    }

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1')",
        "has conflicting data types when merging table schema",
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithConflictingTagColumns() throws Exception {
    File tsFile1 = new File(tmpDir, "tag-conflict-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }
    File tsFile2 = new File(tmpDir, "tag-conflict-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      generateTable(writer, "table1", Arrays.asList("tag2"), Arrays.asList("s1"), 3, 4);
    }

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1')",
        "Tag columns conflict when merging table schema",
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithConflictingTagAndFieldColumns() throws Exception {
    File tsFile1 = new File(tmpDir, "tag-field-conflict-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      registerTableSchema(writer, "table1", Arrays.asList("shared"), Arrays.asList("s1"));
    }
    File tsFile2 = new File(tmpDir, "tag-field-conflict-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      registerTableSchema(writer, "table1", new ArrayList<>(), Arrays.asList("shared"));
    }

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1')",
        "conflicting categories when merging table schema",
        DATABASE_NAME);
  }

  @Test
  public void testReadMultipleTsFilesWithConflictingFieldAndTagColumns() throws Exception {
    File tsFile1 = new File(tmpDir, "field-tag-conflict-1.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile1)) {
      registerTableSchema(writer, "table1", new ArrayList<>(), Arrays.asList("shared"));
    }
    File tsFile2 = new File(tmpDir, "field-tag-conflict-2.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile2)) {
      registerTableSchema(writer, "table1", Arrays.asList("shared"), Arrays.asList("s1"));
    }

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '"
            + toSqlPath(tsFile1)
            + ","
            + toSqlPath(tsFile2)
            + "', TABLE_NAME => 'table1')",
        "conflicting categories when merging table schema",
        DATABASE_NAME);
  }

  @Test
  public void testReadTsFileWithoutTableNameWhenMultipleTablesExist() throws Exception {
    File tsFile = new File(tmpDir, "multiple-tables.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
      generateTable(writer, "table2", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(tsFile) + "')",
        "Cannot infer table name from TsFile because multiple tables are found",
        DATABASE_NAME);
  }

  @Test
  public void testReadSpecifiedInvalidFileFails() throws IOException {
    File invalidFile = new File(tmpDir, "invalid-file.txt");
    Files.write(invalidFile.toPath(), new byte[] {1, 2, 3});

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(invalidFile) + "')",
        "not a valid TsFile",
        DATABASE_NAME);
  }

  @Test
  public void testReadDirectoryOnlyScansValidTsFileSuffixFiles() throws Exception {
    File scanDir = new File(tmpDir, "scan-dir");
    File nestedDir = new File(scanDir, "nested");
    Files.createDirectories(nestedDir.toPath());

    File validTsFile = new File(nestedDir, "valid.tsfile");
    try (TsFileWriter writer = new TsFileWriter(validTsFile)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 2);
    }

    File invalidTsFile = new File(scanDir, "invalid.tsfile");
    Files.write(invalidTsFile.toPath(), new byte[] {1, 2, 3});

    File validFileWithoutTsFileSuffix = new File(scanDir, "valid.data");
    try (TsFileWriter writer = new TsFileWriter(validFileWithoutTsFileSuffix)) {
      generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 3, 4);
    }

    String[] expectedHeader = new String[] {"time", "tag1", "s1"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,1,",
          "1970-01-01T00:00:00.002Z,tag1_1,2,",
          "1970-01-01T00:00:00.001Z,tag1_2,1,",
          "1970-01-01T00:00:00.002Z,tag1_2,2,",
        };
    tableResultSetEqualTest(
        "SELECT time, tag1, s1 FROM read_tsfile(PATHS => '"
            + toSqlPath(scanDir)
            + "', TABLE_NAME => 'table1') ORDER BY tag1, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testReadTsFileWithInvalidPaths() throws IOException {
    File missingFile = new File(tmpDir, "missing.tsfile");
    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(missingFile) + "')",
        "TsFile path does not exist",
        DATABASE_NAME);

    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    File dataDir =
        new File(dataNodeWrapper.getDataNodeDir() + File.separator + "data", "forbidden.tsfile");
    Files.createDirectories(dataDir.getParentFile().toPath());
    Files.write(dataDir.toPath(), new byte[0]);
    try (Connection connection =
            EnvFactory.getEnv()
                .getWriteOnlyConnectionWithSpecifiedDataNode(
                    dataNodeWrapper, BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      statement.execute("SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(dataDir) + "')");
      fail("Expected read_tsfile to reject paths under the current DataNode data directory");
    } catch (SQLException e) {
      assertTrue(
          e.getMessage(),
          e.getMessage().contains("is not allowed because it may access IoTDB data directory"));
    }
  }

  @Test
  public void testZeroPrivilegeUserCanReadAllowedTsFile() throws Exception {
    File tsFile = new File(tmpDir, "zero-privilege.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }

    tableResultSetEqualTest(
        readTableQuery(tsFile),
        new String[] {"time", "tag1", "tag2", "s1", "s2"},
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,tag2_1,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_1,tag2_1,2,2,",
          "1970-01-01T00:00:00.001Z,tag1_2,tag2_2,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_2,tag2_2,2,2,",
        },
        READ_TSFILE_USER,
        READ_TSFILE_PASSWORD);
  }

  @Test
  public void testReadTsFileRejectsPathsOutsideAllowedDirsBeforeProbing() throws Exception {
    File outsideDir = Files.createTempDirectory("read-tsfile-outside").toFile();
    try {
      File outsideFile = new File(outsideDir, "outside.tsfile");
      try (TsFileWriter writer = new TsFileWriter(outsideFile)) {
        generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 1);
      }
      File insideFile = new File(tmpDir, "inside.tsfile");
      try (TsFileWriter writer = new TsFileWriter(insideFile)) {
        generateTable(writer, "table1", Arrays.asList("tag1"), Arrays.asList("s1"), 1, 1);
      }

      tableAssertTestFail(
          readAllColumnsQuery(outsideFile), PATH_NOT_ALLOWED_MESSAGE, DATABASE_NAME);
      // A missing path outside the allowlist must be rejected for the same reason as an existing
      // one, so the error cannot be used to probe the host filesystem.
      tableAssertTestFail(
          readAllColumnsQuery(new File(outsideDir, "missing.tsfile")),
          PATH_NOT_ALLOWED_MESSAGE,
          DATABASE_NAME);
      tableAssertTestFail(
          "SELECT * FROM read_tsfile(PATHS => '"
              + toSqlPath(insideFile)
              + ","
              + toSqlPath(outsideFile)
              + "')",
          PATH_NOT_ALLOWED_MESSAGE,
          DATABASE_NAME);
    } finally {
      deleteTmpDir(outsideDir);
    }
  }

  @Test
  public void testReadTsFileAllowedDirsHotReload() throws Exception {
    File tsFile = new File(tmpDir, "hot-reload.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer, "table1", Arrays.asList("tag1", "tag2"), Arrays.asList("s1", "s2"), 1, 2);
    }
    String sql = readTableQuery(tsFile);
    String[] expectedHeader = new String[] {"time", "tag1", "tag2", "s1", "s2"};
    String[] expectedRows =
        new String[] {
          "1970-01-01T00:00:00.001Z,tag1_1,tag2_1,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_1,tag2_1,2,2,",
          "1970-01-01T00:00:00.001Z,tag1_2,tag2_2,1,1,",
          "1970-01-01T00:00:00.002Z,tag1_2,tag2_2,2,2,",
        };

    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      setReadTsFileAllowedDirs(statement, "");
      tableAssertTestFail(sql, PATH_NOT_ALLOWED_MESSAGE, DATABASE_NAME);

      setReadTsFileAllowedDirs(statement, toSqlPath(tmpDir));
      tableResultSetEqualTest(sql, expectedHeader, expectedRows, DATABASE_NAME);

      // Narrowing the allowlist to a sibling directory removes access without a restart.
      setReadTsFileAllowedDirs(statement, toSqlPath(corruptedTmpDir));
      tableAssertTestFail(sql, PATH_NOT_ALLOWED_MESSAGE, DATABASE_NAME);
    } finally {
      try (Connection connection = EnvFactory.getEnv().getTableConnection();
          Statement statement = connection.createStatement()) {
        setReadTsFileAllowedDirs(statement, toSqlPath(allowedRoot));
      }
    }
  }

  @Test
  public void testSetReadTsFileAllowedDirsRequiresSecurityPrivilege() throws Exception {
    SQLException denied =
        setReadTsFileAllowedDirsAs(SYSTEM_USER, READ_TSFILE_PASSWORD, toSqlPath(corruptedTmpDir));
    if (denied == null) {
      fail("A user with only the SYSTEM privilege must not change read_tsfile_allowed_dirs");
    }
    assertTrue(denied.getMessage(), denied.getMessage().contains("SECURITY"));

    try {
      assertNull(
          "A user with the SECURITY privilege must be able to change read_tsfile_allowed_dirs",
          setReadTsFileAllowedDirsAs(
              SECURITY_USER, READ_TSFILE_PASSWORD, toSqlPath(corruptedTmpDir)));
      // Confirm the change was applied to the DataNode configuration.
      tableAssertTestFail(
          readAllColumnsQuery(new File(tmpDir, "not-allowed-after-reload.tsfile")),
          PATH_NOT_ALLOWED_MESSAGE,
          DATABASE_NAME);
    } finally {
      try (Connection connection = EnvFactory.getEnv().getTableConnection();
          Statement statement = connection.createStatement()) {
        setReadTsFileAllowedDirs(statement, toSqlPath(allowedRoot));
      }
    }
  }

  // A malformed metadata-index node must cause read_tsfile to report the corrupt source file.
  @Test
  public void testReadTsFileWithCorruptedMetadataIndexNode() throws Exception {
    File tsFile = new File(corruptedTmpDir, "corrupt-meta.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer,
          "table1",
          Arrays.asList("tag1"),
          Arrays.asList("s1"),
          TSDataType.INT64,
          1,
          1,
          TSFileDescriptor.getInstance().getConfig().getMaxDegreeOfIndexNode() + 1);
    }

    // TsFile layout: [Header] [Data] [MetadataIndex Tree] [TsFileMetadata] [Magic][Size]
    //                                    ↑                         ↑ fileMetadataPos
    //
    // More devices than the maximum index-node degree force the root device node into
    // TsFileMetadata and its child device index nodes onto disk immediately before it.
    // MetadataIndexNode serialization:
    //   [entryCount (varInt)] [entry1]...[entryN] [endOffset (long, 8B)] [nodeType (1B)]
    //   nodeType valid values: 0=INTERNAL_DEVICE, 1=LEAF_DEVICE, 2=INTERNAL_MEASUREMENT,
    // 3=LEAF_MEASUREMENT
    //   Therefore fileMetadataPos - 1 is the nodeType of the last child device index node.
    long fileMetadataPos;
    try (TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      fileMetadataPos = reader.getFileMetadataPos();
    }

    byte[] fileBytes = Files.readAllBytes(tsFile.toPath());
    // Corrupt the nodeType byte to 0xFF (all valid types are 0-3).
    fileBytes[(int) fileMetadataPos - 1] = (byte) 0xFF;
    Files.write(tsFile.toPath(), fileBytes);

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(tsFile) + "')",
        "Failed to read metadata index node from TsFile: " + tsFile,
        CORRUPTED_DATABASE_NAME);
  }

  // Corrupt chunk bytes must fail while read_tsfile opens and scans the source file.
  @Test
  public void testReadTsFileWithCorruptedChunkDataOrPageReader() throws Exception {
    File tsFile = new File(corruptedTmpDir, "corrupt-chunk-or-page-reader.tsfile");
    try (TsFileWriter writer = new TsFileWriter(tsFile)) {
      generateTable(
          writer,
          "table1",
          Arrays.asList("tag1"),
          Arrays.asList("s1"),
          TSDataType.INT64,
          1,
          100,
          2);
    }

    corruptDataSection(tsFile);

    tableAssertTestFail(
        "SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(tsFile) + "')",
        "Failed to read chunk data or load page reader from TsFile: " + tsFile,
        CORRUPTED_DATABASE_NAME);
  }

  // A table scan must report corruption encountered after its first result batch.
  @Test
  public void testNormalQueryWithCorruptedChunkDataOrPageReader() throws Exception {
    String tableName = "corrupt_table";
    // 1. Create table and insert data via session — generates TsFiles in the data directory
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + CORRUPTED_DATABASE_NAME);
      statement.execute(
          "CREATE TABLE " + tableName + "(device_id STRING TAG, s1 INT64 FIELD, s2 INT64 FIELD)");
      for (int i = 1; i <= 200; i++) {
        statement.execute(
            "INSERT INTO "
                + tableName
                + "(time, device_id, s1, s2) VALUES("
                + i
                + ", 'd"
                + (i % 10)
                + "', "
                + i
                + ", "
                + (i * 10)
                + ")");
      }
      statement.execute("FLUSH");
    }

    // 2. Find a generated TsFile in this database's data directory on any DataNode
    List<File> databaseSequenceDirs = new ArrayList<>();
    File tsFile = null;
    for (DataNodeWrapper dataNodeWrapper : EnvFactory.getEnv().getDataNodeWrapperList()) {
      File databaseSequenceDir =
          new File(
              dataNodeWrapper.getDataNodeDir(),
              "data" + File.separator + "sequence" + File.separator + CORRUPTED_DATABASE_NAME);
      databaseSequenceDirs.add(databaseSequenceDir);
      tsFile = findTsFileRecursively(databaseSequenceDir);
      if (tsFile != null) {
        break;
      }
    }
    if (tsFile == null) {
      fail("Could not find TsFile in any DataNode data directory: " + databaseSequenceDirs);
    }

    // 3. Corrupt the data section of the TsFile
    corruptDataSection(tsFile);

    // 4. Query — should fail with a corruption message that does NOT include the file path
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + CORRUPTED_DATABASE_NAME);
      statement.setFetchSize(1);
      SQLException exception =
          assertThrows(
              SQLException.class,
              () -> {
                try (ResultSet resultSet =
                    statement.executeQuery("SELECT * FROM " + tableName + " ORDER BY time")) {
                  assertTrue(
                      "Expected an initial row before the corrupted batch", resultSet.next());
                  drainResultSet(resultSet);
                }
              });
      assertTrue(
          exception.getMessage(),
          exception
              .getMessage()
              .contains(
                  "Failed to read chunk data or load page reader. The TsFile may be corrupted,"
                      + " please check the logs for the corrupted file path."));
    }
  }

  private static void generateTable(
      TsFileWriter writer,
      String tableName,
      List<String> tagColumns,
      List<String> fieldColumns,
      long startTime,
      long endTime)
      throws IOException, WriteProcessException {
    generateTable(
        writer, tableName, tagColumns, fieldColumns, TSDataType.INT64, startTime, endTime);
  }

  private static void generateTable(
      TsFileWriter writer,
      String tableName,
      List<String> tagColumns,
      List<String> fieldColumns,
      TSDataType fieldType,
      long startTime,
      long endTime)
      throws IOException, WriteProcessException {
    List<String> columnNames = new ArrayList<>(tagColumns.size() + fieldColumns.size());
    List<TSDataType> columnTypes = new ArrayList<>(tagColumns.size() + fieldColumns.size());
    List<ColumnCategory> columnCategories =
        new ArrayList<>(tagColumns.size() + fieldColumns.size());
    for (String tagColumn : tagColumns) {
      columnNames.add(tagColumn);
      columnTypes.add(TSDataType.STRING);
      columnCategories.add(ColumnCategory.TAG);
    }
    for (String fieldColumn : fieldColumns) {
      columnNames.add(fieldColumn);
      columnTypes.add(fieldType);
      columnCategories.add(ColumnCategory.FIELD);
    }

    writer.registerTableSchema(
        new TableSchema(tableName, columnNames, columnTypes, columnCategories));
    Tablet tablet = new Tablet(tableName, columnNames, columnTypes, columnCategories);
    for (int deviceIndex = 1; deviceIndex <= 2; deviceIndex++) {
      for (long time = startTime; time <= endTime; time++) {
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, time);
        for (int i = 0; i < tagColumns.size(); i++) {
          tablet.addValue(row, i, tagColumns.get(i) + "_" + deviceIndex);
        }
        for (int i = 0; i < fieldColumns.size(); i++) {
          addFieldValue(tablet, row, tagColumns.size() + i, fieldType, time);
        }
        if (tablet.getRowSize() == tablet.getMaxRowNumber()) {
          writer.writeTable(tablet);
          tablet.reset();
        }
      }
    }
    if (tablet.getRowSize() != 0) {
      writer.writeTable(tablet);
    }
  }

  private static void registerTableSchema(
      TsFileWriter writer, String tableName, List<String> tagColumns, List<String> fieldColumns)
      throws IOException {
    List<String> columnNames = new ArrayList<>(tagColumns.size() + fieldColumns.size());
    List<TSDataType> columnTypes = new ArrayList<>(tagColumns.size() + fieldColumns.size());
    List<ColumnCategory> columnCategories =
        new ArrayList<>(tagColumns.size() + fieldColumns.size());
    for (String tagColumn : tagColumns) {
      columnNames.add(tagColumn);
      columnTypes.add(TSDataType.STRING);
      columnCategories.add(ColumnCategory.TAG);
    }
    for (String fieldColumn : fieldColumns) {
      columnNames.add(fieldColumn);
      columnTypes.add(TSDataType.INT64);
      columnCategories.add(ColumnCategory.FIELD);
    }

    writer.registerTableSchema(
        new TableSchema(tableName, columnNames, columnTypes, columnCategories));
  }

  private static void addFieldValue(
      Tablet tablet, int row, int column, TSDataType fieldType, long time) {
    if (fieldType == TSDataType.DOUBLE) {
      tablet.addValue(row, column, (double) time);
      return;
    }
    tablet.addValue(row, column, time);
  }

  /**
   * Corrupts a block of bytes in the data section of a TsFile (between the header and the
   * MetadataIndex tree) to exercise the combined chunk-data/page-reader loading stage. Uses {@link
   * TsFileSequenceReader} to read {@code metaOffset} from TsFileMetadata so metadata is not
   * corrupted.
   *
   * <p>TsFile layout: [Header] [Data chunks] [MetadataIndex Tree] [TsFileMetadata] [Magic][Size] ↑
   * metaOffset
   */
  private static void corruptDataSection(File tsFile) throws IOException {
    long metaOffset;
    try (TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      metaOffset = reader.readFileMetadata().getMetaOffset();
    }

    byte[] fileBytes = Files.readAllBytes(tsFile.toPath());
    int magicLen = TSFileConfig.MAGIC_STRING.getBytes().length;
    int dataStart = magicLen + Byte.BYTES;
    int dataEnd = (int) metaOffset;
    // Corrupt bytes in the middle of the data section to make chunk/page-reader loading fail.
    int middle = dataStart + (dataEnd - dataStart) / 2;
    int corruptLen = Math.min(512, dataEnd - middle);
    for (int i = 0; i < corruptLen; i++) {
      fileBytes[middle + i] ^= 0xFF;
    }
    Files.write(tsFile.toPath(), fileBytes);
  }

  private static File findTsFileRecursively(File dir) {
    if (dir == null || !dir.exists()) {
      return null;
    }
    File[] files = dir.listFiles();
    if (files == null) {
      return null;
    }
    for (File file : files) {
      if (file.isDirectory()) {
        File found = findTsFileRecursively(file);
        if (found != null) {
          return found;
        }
      } else if (file.getName().endsWith(".tsfile") && file.length() > 0) {
        return file;
      }
    }
    return null;
  }

  private static void generateTable(
      TsFileWriter writer,
      String tableName,
      List<String> tagColumns,
      List<String> fieldColumns,
      TSDataType fieldType,
      long startTime,
      long endTime,
      int deviceCount)
      throws IOException, WriteProcessException {
    List<String> columnNames = new ArrayList<>(tagColumns.size() + fieldColumns.size());
    List<TSDataType> columnTypes = new ArrayList<>(tagColumns.size() + fieldColumns.size());
    List<ColumnCategory> columnCategories =
        new ArrayList<>(tagColumns.size() + fieldColumns.size());
    for (String tagColumn : tagColumns) {
      columnNames.add(tagColumn);
      columnTypes.add(TSDataType.STRING);
      columnCategories.add(ColumnCategory.TAG);
    }
    for (String fieldColumn : fieldColumns) {
      columnNames.add(fieldColumn);
      columnTypes.add(fieldType);
      columnCategories.add(ColumnCategory.FIELD);
    }

    writer.registerTableSchema(
        new TableSchema(tableName, columnNames, columnTypes, columnCategories));
    Tablet tablet = new Tablet(tableName, columnNames, columnTypes, columnCategories);
    for (int deviceIndex = 1; deviceIndex <= deviceCount; deviceIndex++) {
      for (long time = startTime; time <= endTime; time++) {
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, time);
        for (int i = 0; i < tagColumns.size(); i++) {
          tablet.addValue(row, i, tagColumns.get(i) + "_" + deviceIndex);
        }
        for (int i = 0; i < fieldColumns.size(); i++) {
          tablet.addValue(row, tagColumns.size() + i, time);
        }
        if (tablet.getRowSize() == tablet.getMaxRowNumber()) {
          writer.writeTable(tablet);
          tablet.reset();
        }
      }
    }
    if (tablet.getRowSize() != 0) {
      writer.writeTable(tablet);
    }
  }

  private static String toSqlPath(File file) {
    return file.getAbsolutePath().replace("\\", "\\\\").replace("'", "''");
  }

  private static String readTableQuery(File file) {
    return "SELECT time, tag1, tag2, s1, s2 FROM read_tsfile(PATHS => '"
        + toSqlPath(file)
        + "', TABLE_NAME => 'table1') ORDER BY tag1, tag2, time";
  }

  private static String readAllColumnsQuery(File file) {
    return "SELECT * FROM read_tsfile(PATHS => '" + toSqlPath(file) + "')";
  }

  private static void setReadTsFileAllowedDirs(Statement statement, String dirs)
      throws SQLException {
    statement.execute("set configuration \"read_tsfile_allowed_dirs\"='" + dirs + "'");
  }

  private static SQLException setReadTsFileAllowedDirsAs(String user, String password, String dirs)
      throws SQLException {
    try (Connection connection =
            EnvFactory.getEnv().getConnection(user, password, BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      try {
        setReadTsFileAllowedDirs(statement, dirs);
        return null;
      } catch (SQLException e) {
        return e;
      }
    }
  }

  private static void deleteTmpDir(File directory) {
    if (directory == null || !directory.exists()) {
      return;
    }
    File[] files = directory.listFiles();
    if (files != null) {
      for (File file : files) {
        deleteRecursively(file);
      }
    }
    try {
      Files.delete(directory.toPath());
    } catch (IOException ignored) {
      // ignore
    }
  }

  private static void deleteRecursively(File file) {
    if (file.isDirectory()) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) {
          deleteRecursively(child);
        }
      }
    }
    try {
      Files.delete(file.toPath());
    } catch (IOException ignored) {
      // ignore
    }
  }
}
