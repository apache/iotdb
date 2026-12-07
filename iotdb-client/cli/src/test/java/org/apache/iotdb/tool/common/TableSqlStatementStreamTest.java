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

package org.apache.iotdb.tool.common;

import org.apache.iotdb.cli.i18n.CliMessages;

import org.junit.Test;

import java.io.CharArrayReader;
import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TableSqlStatementStreamTest {

  @Test
  public void testDataImportStopsReadingAnUnclosedTokenAtTheLimit() {
    int limit = 32;
    String complete = "insert into t(time,v) values(1,1)";
    String prefix = complete + ";\ninsert into t(time,v) values(2,";
    for (String opener : List.of("'", "/*")) {
      CountingReader input = new CountingReader(prefix + opener + "123\n".repeat(limit));
      List<String> statements = new ArrayList<>();
      IOException error =
          assertThrows(
              IOException.class,
              () ->
                  TableSqlStatementStream.forEachSqlStatement(input, true, statements::add, limit));
      assertEquals(
          String.format(
              CliMessages
                  .EXCEPTION_SQL_TOKEN_AT_LINE_ARG_EXCEEDS_THE_DATA_IMPORT_LOOKAHEAD_LIMIT_OF_ARG_CODE_POINTS_0BD288E0,
              2,
              limit),
          error.getMessage());
      assertTrue(input.charactersRead() <= prefix.length() + limit);
      assertEquals(List.of(complete), statements);
    }
  }

  @Test
  public void testDataLookaheadAppliesToEachToken() throws IOException {
    int limit = 16;
    // Two quotes and one lookahead character fit alongside the payload at the limit.
    String atLimit = "insert into t(time,v) values(1,'" + "x".repeat(limit - 3) + "')";
    String padding = "\n" + " \t".repeat(limit) + "\r\n";
    List<String> expected = Collections.nCopies(5, atLimit);
    List<String> statements = new ArrayList<>();
    TableSqlStatementStream.forEachSqlStatement(
        new StringReader(String.join(padding, expected)), true, statements::add, limit);
    assertEquals(expected, statements);
  }

  @Test
  public void testSchemaImportKeepsLongMultilineTokens() throws IOException {
    String sql = "CREATE TABLE t (v STRING FIELD COMMENT 'first\nsecond; third')";
    List<String> statements = new ArrayList<>();
    TableSqlStatementStream.forEachSqlStatement(
        new StringReader(sql + ";"), false, statements::add, 8);
    assertEquals(List.of(sql), statements);
  }

  private static class CountingReader extends CharArrayReader {
    CountingReader(String input) {
      super(input.toCharArray());
    }

    int charactersRead() {
      return pos;
    }
  }
}
