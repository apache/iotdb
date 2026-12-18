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
import org.apache.iotdb.tool.common.TableSqlStatementStream.IncompleteStatementException;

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
      IncompleteStatementException error =
          assertThrows(
              IncompleteStatementException.class,
              () ->
                  TableSqlStatementStream.forEachSqlStatement(input, true, statements::add, limit));
      assertEquals(
          String.format(
              CliMessages
                  .EXCEPTION_SQL_LOOKAHEAD_AT_LINE_ARG_EXHAUSTED_THE_DATA_IMPORT_BUDGET_OF_ARG_CODE_POINTS_0DAE9C10,
              2,
              limit),
          error.getMessage());
      assertEquals(complete.length() + 2, error.getRetryOffset());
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

    // A token of exactly 'limit' code points leaves no room for the next character.
    String overLimit = "'" + "x".repeat(limit - 2) + "';";
    assertThrows(
        IncompleteStatementException.class,
        () ->
            TableSqlStatementStream.forEachSqlStatement(
                new StringReader(overLimit), true, statements::add, limit));
  }

  @Test
  public void testRetryOffsetCountsUtf16CharactersThroughEachDelimiter() {
    String complete = "SELECT '\uD83D\uDE80\r\nsecond'";
    String tail = "  SELECT 'unfinished";
    for (String delimiter : List.of(";", "\r\n", "\r", "\n")) {
      String prefix = complete + delimiter;
      List<String> statements = new ArrayList<>();
      IncompleteStatementException error =
          assertThrows(
              IncompleteStatementException.class,
              () ->
                  TableSqlStatementStream.forEachDataStatement(
                      new StringReader(prefix + tail), statements::add));
      assertEquals(prefix.length(), error.getRetryOffset());
      assertEquals(List.of(complete), statements);
    }
  }

  @Test
  public void testBareCarriageReturnsInDataAndComments() {
    String first = "SELECT 'one\rtwo' -- inline\r";
    String second = "SELECT /* three\rfour */ 2";
    String prefix = first + second + "\r";
    List<String> statements = new ArrayList<>();
    IncompleteStatementException error =
        assertThrows(
            IncompleteStatementException.class,
            () ->
                TableSqlStatementStream.forEachDataStatement(
                    new StringReader(prefix + "'unfinished"), statements::add));
    assertEquals(List.of(first, second), statements);
    assertEquals(prefix.length(), error.getRetryOffset());
    assertEquals(
        String.format(CliMessages.EXCEPTION_UNTERMINATED_QUOTE_ARG_AT_LINE_ARG_D26DE017, "'", 5),
        error.getMessage());
  }

  @Test
  public void testDataImportEmitsStatementBeforeReadingBlankLines() throws IOException {
    String sql = "insert into t(time,v) values(1,1)";
    CountingReader input = new CountingReader(sql + "\n" + " \t\r\n".repeat(100));
    List<String> statements = new ArrayList<>();
    TableSqlStatementStream.forEachDataStatement(
        input,
        statement -> {
          assertTrue(input.charactersRead() <= sql.length() + 2);
          statements.add(statement);
        });
    assertEquals(List.of(sql), statements);
  }

  @Test
  public void testDataWhitespacePreservesCommentsAndErrorLine() {
    String first = "insert\t into t(time,v) values(1,1) -- inline\r\n";
    String second = "insert into t(time,v) /* first\nsecond */ values(2,2)";
    StringReader input = new StringReader(" \t\n" + first + second + " \t\r\n\n\t 'open");
    List<String> statements = new ArrayList<>();
    IOException error =
        assertThrows(
            IOException.class,
            () -> TableSqlStatementStream.forEachDataStatement(input, statements::add));
    assertEquals(List.of(first, second), statements);
    assertEquals(
        String.format(CliMessages.EXCEPTION_UNTERMINATED_QUOTE_ARG_AT_LINE_ARG_D26DE017, "'", 6),
        error.getMessage());
  }

  @Test
  public void testDataImportTrimsLongTrailingSpacesAndPreservesInternalSpaces() throws IOException {
    int limit = 8;
    String sql = "SELECT" + "\t ".repeat(limit / 2) + "1";
    for (String padding : List.of(" \t", "\t ".repeat(limit))) {
      List<String> statements = new ArrayList<>();
      String input = sql + padding + ";" + sql + padding + "\n" + sql + padding;
      TableSqlStatementStream.forEachSqlStatement(
          new StringReader(input), true, statements::add, limit);
      assertEquals(List.of(sql, sql, sql), statements);
    }

    StringReader input = new StringReader(sql + "\nSELECT" + " ".repeat(limit + 1) + "1");
    List<String> statements = new ArrayList<>();
    IncompleteStatementException error =
        assertThrows(
            IncompleteStatementException.class,
            () -> TableSqlStatementStream.forEachSqlStatement(input, true, statements::add, limit));
    assertEquals(List.of(sql), statements);
    assertEquals(sql.length() + 1, error.getRetryOffset());
    assertEquals(
        String.format(
            CliMessages
                .EXCEPTION_INTERNAL_WHITESPACE_AT_LINE_ARG_EXCEEDS_THE_DATA_IMPORT_LIMIT_OF_ARG_CHARACTERS_68F9E9FE,
            2,
            limit),
        error.getMessage());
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
