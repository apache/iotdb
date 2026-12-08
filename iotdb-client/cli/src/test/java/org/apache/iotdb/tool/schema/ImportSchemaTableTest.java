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
import org.apache.iotdb.tool.common.TableSqlStatementStream;

import org.junit.Test;

import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class ImportSchemaTableTest {

  @Test
  public void testAdjacentStatementsAndFinalStatementWithoutDelimiter() throws IOException {
    String drop = "DROP TABLE IF EXISTS measurements";
    String create = "CREATE TABLE measurements (v INT64 FIELD COMMENT 'intake; exhaust')";
    assertEquals(List.of(drop, create), splitStatements(drop + ";" + create));
  }

  @Test
  public void testQuotedIdentifiersAndMultilineCommentsKeepSemicolons() throws IOException {
    String drop = "DROP TABLE IF EXISTS \"room\"\";one\"";
    String create =
        "\nCREATE TABLE \"room\"\";one\" (v INT64 FIELD COMMENT 'operator''s;\ncalibration')";
    assertEquals(List.of(drop, create), splitStatements(drop + ";" + create + ";\n"));
  }

  @Test
  public void testPrefixedLiteralsAndBackquotedIdentifiersStayIntact() throws IOException {
    String sql = "SELECT U&'a'';b', X'AB', `a``;b`";
    assertEquals(List.of(sql), splitStatements(sql + ";"));
  }

  @Test
  public void testUnterminatedQuotesEmitNoStatements() {
    for (String opener : List.of("'", "U&'", "X'", "\"", "`")) {
      StringReader input = new StringReader("\n" + opener + "one; two");
      List<String> statements = new ArrayList<>();
      IOException error =
          assertThrows(
              IOException.class,
              () -> TableSqlStatementStream.forEachSqlStatement(input, false, statements::add));
      assertEquals(
          String.format(
              CliMessages.EXCEPTION_UNTERMINATED_QUOTE_ARG_AT_LINE_ARG_D26DE017,
              opener.charAt(opener.length() - 1),
              2),
          error.getMessage());
      assertEquals(List.of(), statements);
    }
  }

  @Test
  public void testUnterminatedQuoteDiscardsOnlyIncompleteStatement() {
    String complete = "SELECT 'one; two'";
    StringReader input = new StringReader(complete + "; SELECT 'three''; four");
    List<String> statements = new ArrayList<>();
    assertThrows(
        IOException.class,
        () -> TableSqlStatementStream.forEachSqlStatement(input, false, statements::add));
    assertEquals(List.of(complete), statements);
  }

  @Test
  public void testLineAndBlockCommentsKeepSemicolons() throws IOException {
    String create = "-- input; units\nCREATE TABLE t (v /* unit; scale */ INT64 FIELD)";
    assertEquals(List.of(create), splitStatements(create + ";"));
  }

  @Test
  public void testCommentOnlyInput() throws IOException {
    assertEquals(List.of(), splitStatements("-- first; comment\n; /* second; comment */"));
  }

  @Test
  public void testUnterminatedBlockCommentEmitsNoStatements() {
    StringReader input = new StringReader("/* paused;\nSELECT 1;");
    List<String> statements = new ArrayList<>();
    assertThrows(
        IOException.class,
        () -> TableSqlStatementStream.forEachSqlStatement(input, false, statements::add));
    assertEquals(List.of(), statements);
  }

  @Test
  public void testUnterminatedBlockCommentDiscardsIncompleteStatement() {
    String complete = "SELECT 6 / 2, '/*'";
    StringReader input = new StringReader(complete + ";\nSELECT 3 /* unfinished");
    List<String> statements = new ArrayList<>();
    IOException error =
        assertThrows(
            IOException.class,
            () -> TableSqlStatementStream.forEachSqlStatement(input, false, statements::add));
    assertEquals(
        String.format(
            CliMessages.EXCEPTION_UNTERMINATED_BLOCK_COMMENT_STARTING_AT_LINE_ARG_E08CEA95, 2),
        error.getMessage());
    assertEquals(List.of(complete), statements);
  }

  @Test
  public void testStatementsAcrossIntegerIndexLimit() throws IOException {
    String drop = "DROP TABLE t";
    String create = "CREATE TABLE t (v INT64 FIELD COMMENT 'intake; exhaust')";
    class NearLimitStream extends TableSqlStatementStream {
      NearLimitStream() {
        super(new StringReader(drop + ";" + create));
        // Leave room for the first delimiter and lookahead, but not the second statement.
        currentCharIndex = Integer.MAX_VALUE - drop.length() - 8;
      }

      void collect(List<String> result) throws IOException {
        forEachStatement(false, result::add);
      }
    }

    List<String> statements = new ArrayList<>();
    new NearLimitStream().collect(statements);
    assertEquals(List.of(drop, create), statements);
  }

  @Test
  public void testDataImportPreservesQuotedLineEndings() throws IOException {
    String first = "insert into t(time,v) values(1,'first'';\r\nsecond\nthird')";
    String next = "insert into t(time,v) values(2,'next')";
    List<String> statements = new ArrayList<>();
    TableSqlStatementStream.forEachSqlStatement(
        new StringReader(first + ";\n" + next + "\r\n" + next), true, statements::add);
    assertEquals(List.of(first, next, next), statements);
  }

  @Test
  public void testDataImportStopsAtUnterminatedQuoteOrComment() {
    String complete = "INSERT INTO t(time,v) VALUES (1,10)";
    for (String opener : List.of("/*", "'", "\"", "`")) {
      StringReader input =
          new StringReader(
              complete + "\n" + opener + "unfinished; INSERT INTO t(time,v) VALUES (2,20);");
      List<String> statements = new ArrayList<>();
      assertThrows(
          IOException.class,
          () -> TableSqlStatementStream.forEachSqlStatement(input, true, statements::add));
      assertEquals(opener, List.of(complete), statements);
    }
  }

  private List<String> splitStatements(String sql) throws IOException {
    List<String> statements = new ArrayList<>();
    TableSqlStatementStream.forEachSqlStatement(new StringReader(sql), false, statements::add);
    return statements;
  }
}
