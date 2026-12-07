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

import org.apache.iotdb.cli.i18n.CliMessages;
import org.apache.iotdb.cli.utils.IoTPrinter;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.data.ImportDataScanTool;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

public abstract class AbstractImportSchema extends AbstractSchemaTool implements Runnable {

  private static final IoTPrinter ioTPrinter = new IoTPrinter(System.out);
  protected volatile boolean importFailed;

  public abstract void init()
      throws InterruptedException, IoTDBConnectionException, StatementExecutionException;

  @Override
  public void run() {
    String filePath;
    while ((filePath = ImportDataScanTool.pollFromQueue()) != null) {
      try {
        File file = new File(filePath);
        if (!sqlDialectTree && file.getName().endsWith(Constants.SQL_SUFFIXS)) {
          importSchemaFromSqlFile(file);
        } else if (sqlDialectTree && file.getName().endsWith(Constants.CSV_SUFFIXS)) {
          importSchemaFromCsvFile(file);
        } else {
          ioTPrinter.println(
              String.format(
                  CliMessages
                      .MESSAGE_ARG_THE_FILE_NAME_MUST_END_WITH_CSV_WHEN_SQL_DIALECT_TREE_OR_SQL_WHEN_SQL_DIALECT_TABLE_7A2FD49A,
                  String.valueOf(file.getName())));
        }
      } catch (Exception e) {
        importFailed = true;
        ioTPrinter.println(
            String.format(
                CliMessages.EXCEPTION_UNEXPECTED_ERROR_OCCURRED_ARG_402FA331,
                String.valueOf(e.getMessage())));
      }
    }
  }

  int importFiles() {
    importFailed = false;
    List<Thread> workers = new ArrayList<>(threadNum);
    for (int i = 0; i < threadNum; i++) {
      Thread worker = new Thread(this);
      worker.start();
      workers.add(worker);
    }
    boolean interrupted = false;
    for (Thread worker : workers) {
      while (worker.isAlive()) {
        try {
          worker.join();
        } catch (InterruptedException e) {
          interrupted = true;
          ioTPrinter.println(
              String.format(
                  CliMessages.EXCEPTION_IMPORTDATA_THREAD_JOIN_INTERRUPTED_ARG_B94FC04B,
                  String.valueOf(e.getMessage())));
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
      return Constants.CODE_ERROR;
    }
    if (importFailed) {
      return Constants.CODE_ERROR;
    }
    ioTPrinter.println(Constants.IMPORT_COMPLETELY);
    return Constants.CODE_OK;
  }

  public static void init(AbstractImportSchema instance) {
    instance.importFiles();
  }

  protected abstract void importSchemaFromSqlFile(File file);

  protected abstract void importSchemaFromCsvFile(File file);

  protected void processSuccessFile() {
    loadFileSuccessfulNum.increment();
  }
}
