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
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.tool.common.Constants;

import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

import static org.apache.iotdb.commons.schema.SchemaConstant.AUDIT_DATABASE;
import static org.apache.iotdb.commons.schema.SchemaConstant.SYSTEM_DATABASE;

public class ExportSchemaTree extends AbstractExportSchema {

  /** Replaced by the tests, so that the summary an export prints can be asserted. */
  static IoTPrinter ioTPrinter = new IoTPrinter(System.out);

  /**
   * Replaced by the tests with a mocked session, so that one SHOW TIMESERIES response can be fed.
   */
  static Session session;

  /** The records the export had to leave out because a Tags or Attributes cell was not JSON. */
  static final LongAdder skippedRecordNum = new LongAdder();

  /**
   * The status of the export.
   *
   * @return {@link Constants#CODE_ERROR} when at least one record could not be exported, so that a
   *     lossy export never reports success
   */
  static int exportStatus() {
    return skippedRecordNum.sum() == 0 ? Constants.CODE_OK : Constants.CODE_ERROR;
  }

  public void init()
      throws InterruptedException, IoTDBConnectionException, StatementExecutionException {
    Session.Builder sessionBuilder =
        new Session.Builder()
            .host(host)
            .port(Integer.parseInt(port))
            .username(username)
            .password(password);
    if (useSsl) {
      sessionBuilder = configureSsl(sessionBuilder);
    }
    session = sessionBuilder.build();
    session.open(false);
  }

  @Override
  protected void exportSchemaToSqlFile() {
    throw new UnsupportedOperationException(CliMessages.NOT_SUPPORTED_YET);
  }

  @Override
  protected void exportSchemaToCsvFile(String pathPattern, int index) {
    File file = new File(targetDirectory);
    if (!file.isDirectory()) {
      file.mkdir();
    }
    final String path = targetDirectory + targetFile + index;
    try {
      SessionDataSet sessionDataSet =
          session.executeQueryStatement("show timeseries " + pathPattern, timeout);
      int skippedRecords =
          writeCsvFile(sessionDataSet, path, sessionDataSet.getColumnNames(), linesPerFile);
      sessionDataSet.closeOperationHandle();
      if (skippedRecords > 0) {
        // The file is incomplete, so neither this file nor the run may report success.
        skippedRecordNum.add(skippedRecords);
        ioTPrinter.println(
            String.format(
                CliMessages
                    .MESSAGE_ARG_ARG_RECORDS_COULD_NOT_BE_EXPORTED_BECAUSE_THEIR_TAGS_OR_ATTRIBUTES_ARE_NOT_VALID_JSON_THE_EXPORT_IS_INCOMPLETE_4E2349AB,
                path,
                String.valueOf(skippedRecords)));
      } else {
        ioTPrinter.println(Constants.EXPORT_COMPLETELY);
      }
    } catch (StatementExecutionException | IoTDBConnectionException | IOException e) {
      ioTPrinter.println(
          String.format(
              CliMessages.EXCEPTION_CANNOT_DUMP_RESULT_BECAUSE_ARG_F78D917B,
              String.valueOf(e.getMessage())));
    }
  }

  /**
   * Writes the records of one query into chunk files.
   *
   * @return the number of records that were left out because a Tags or Attributes cell could not be
   *     parsed, so that the caller does not report a complete export
   */
  static int writeCsvFile(
      SessionDataSet sessionDataSet, String filePath, List<String> headers, int linesPerFile)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    int viewTypeIndex = headers.indexOf(Constants.HEADER_VIEW_TYPE);
    int timeseriesIndex = headers.indexOf(Constants.HEADER_TIMESERIES);

    int skippedRecords = 0;
    int fileIndex = 0;
    boolean hasNext = true;
    while (hasNext) {
      int i = 0;
      final String finalFilePath = filePath + "_" + fileIndex + ".csv";
      final CSVPrinterWrapper csvPrinterWrapper = new CSVPrinterWrapper(finalFilePath);
      while (i++ < linesPerFile) {
        if (sessionDataSet.hasNext()) {
          if (i == 1) {
            csvPrinterWrapper.printRecord(Constants.HEAD_COLUMNS_V2);
          }
          RowRecord rowRecord = sessionDataSet.next();
          List<Field> fields = rowRecord.getFields();
          String timeseries = fields.get(timeseriesIndex).getStringValue();
          if (timeseries.startsWith(SYSTEM_DATABASE + ".")
              || timeseries.startsWith(AUDIT_DATABASE + ".")
              || !Constants.BASE_VIEW_TYPE.equals(fields.get(viewTypeIndex).getStringValue())) {
            continue;
          }
          if (!printRecord(csvPrinterWrapper, headers, fields, timeseries)) {
            skippedRecords++;
            continue;
          }
          csvPrinterWrapper.println();
        } else {
          hasNext = false;
          break;
        }
      }
      fileIndex++;
      csvPrinterWrapper.flush();
      csvPrinterWrapper.close();
    }
    return skippedRecords;
  }

  /**
   * Writes the cells of one {@code SHOW TIMESERIES} record.
   *
   * @return {@code false} when the record must be skipped because a Tags or Attributes cell could
   *     not be parsed, in which case nothing has been written for it
   */
  static boolean printRecord(
      CSVPrinterWrapper csvPrinterWrapper,
      List<String> headers,
      List<Field> fields,
      String timeseries) {
    List<String> cells = new ArrayList<>(Constants.HEAD_COLUMNS_V2.size());
    for (String column : Constants.HEAD_COLUMNS_V2) {
      int index = headers.indexOf(column);
      Field field = index < 0 ? null : fields.get(index);
      String fieldStringValue = field == null ? null : field.getStringValue();
      if (Constants.HEADER_TAGS.equals(column) || Constants.HEADER_ATTRIBUTES.equals(column)) {
        Map<String, String> tags;
        try {
          tags = parseJsonCell(fieldStringValue);
        } catch (RuntimeException e) {
          ioTPrinter.println(
              String.format(
                  CliMessages
                      .MESSAGE_FAILED_TO_PARSE_THE_ARG_COLUMN_OF_TIMESERIES_ARG_AS_JSON_THE_RECORD_IS_SKIPPED_ARG_35D898C8,
                  column,
                  timeseries,
                  String.valueOf(e.getMessage())));
          return false;
        }
        cells.add(toJsonCell(tags));
      } else {
        cells.add(
            "null".equals(fieldStringValue) || fieldStringValue == null ? "" : fieldStringValue);
      }
    }
    cells.forEach(csvPrinterWrapper::print);
    return true;
  }
}
