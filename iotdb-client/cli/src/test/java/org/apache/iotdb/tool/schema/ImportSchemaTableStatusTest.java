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

package org.apache.iotdb.tool.schema;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.data.ImportDataScanTool;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ImportSchemaTableStatusTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final Boolean previousDialect = AbstractSchemaTool.sqlDialectTree;
  private final int previousThreadCount = AbstractSchemaTool.threadNum;
  private final String previousFailedDirectory = AbstractSchemaTool.failedFileDirectory;
  private final long previousSuccessCount = AbstractSchemaTool.loadFileSuccessfulNum.sum();

  private final ITableSessionPool sessionPool = mock(ITableSessionPool.class);
  private final ITableSession session = mock(ITableSession.class);

  @Before
  public void setUp() throws Exception {
    AbstractSchemaTool.sqlDialectTree = false;
    AbstractSchemaTool.threadNum = 2;
    AbstractSchemaTool.failedFileDirectory = null;
    when(sessionPool.getSession()).thenReturn(session);
  }

  @After
  public void tearDown() {
    AbstractSchemaTool.sqlDialectTree = previousDialect;
    AbstractSchemaTool.threadNum = previousThreadCount;
    AbstractSchemaTool.failedFileDirectory = previousFailedDirectory;
    AbstractSchemaTool.loadFileSuccessfulNum.reset();
    AbstractSchemaTool.loadFileSuccessfulNum.add(previousSuccessCount);
  }

  @Test
  public void testMixedFilesReturnErrorAndNextImportSucceeds() throws Exception {
    queueFile("unfinished.sql", "/* unfinished");
    Path valid = queueFile("valid.sql", "SELECT 1;");
    assertEquals(Constants.CODE_ERROR, new ImportSchemaTable(sessionPool).importFiles());
    assertEquals(previousSuccessCount + 1, AbstractSchemaTool.loadFileSuccessfulNum.sum());

    ImportDataScanTool.putToQueue(valid.toString());
    assertEquals(Constants.CODE_OK, new ImportSchemaTable(sessionPool).importFiles());
    assertEquals(previousSuccessCount + 2, AbstractSchemaTool.loadFileSuccessfulNum.sum());
    verify(session, times(2)).executeNonQueryStatement("SELECT 1");
  }

  @Test
  public void testExecutionFailureWritesFailedStatementAndReturnsError() throws Exception {
    doThrow(new StatementExecutionException("rejected"))
        .when(session)
        .executeNonQueryStatement("SELECT 1");
    Path input = queueFile("statements.sql", "SELECT 1;SELECT 2;");
    assertEquals(Constants.CODE_ERROR, new ImportSchemaTable(sessionPool).importFiles());
    assertEquals(previousSuccessCount, AbstractSchemaTool.loadFileSuccessfulNum.sum());
    assertEquals("SELECT 1;\n", Files.readString(input.resolveSibling("statements.sql.failed")));
    verify(session).executeNonQueryStatement("SELECT 2");
  }

  private Path queueFile(String name, String content) throws IOException, InterruptedException {
    Path path = temporaryFolder.newFile(name).toPath();
    Files.writeString(path, content);
    ImportDataScanTool.putToQueue(path.toString());
    return path;
  }
}
