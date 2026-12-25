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
import org.apache.iotdb.db.relational.grammar.sql.RelationalSqlLexer;

import org.antlr.v4.runtime.CommonTokenFactory;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.UnbufferedCharStream;

import java.io.IOException;
import java.io.Reader;
import java.util.function.Consumer;

/**
 * Streams table SQL statements using the relational lexer. Both import modes omit semicolon
 * delimiters and skip statements consisting only of whitespace or comments.
 */
public class TableSqlStatementStream extends UnbufferedCharStream {
  // Bound the memory retained while searching for a closing delimiter in a data file. ANTLR
  // stores one int per code point, so the buffer can reach 64 MiB per worker (-tn defaults to 8).
  // The budget includes the lookahead past the token, independently of the RPC frame size.
  private static final int MAX_DATA_LOOKAHEAD_CODE_POINTS = 64 * 1024 * 1024 / Integer.BYTES;

  private final int maxLookahead;
  private int tokenLine;
  // Reader.skip counts UTF-16 characters, whereas ANTLR indexes Unicode code points.
  private long consumedChars;
  private long retryOffset;

  public static class IncompleteStatementException extends IOException {
    private final long retryOffset;

    private IncompleteStatementException(String message, long retryOffset) {
      super(message);
      this.retryOffset = retryOffset;
    }

    /**
     * Returns the UTF-16 offset of the unsubmitted statement in a data file, for use with {@link
     * Reader#skip(long)}. Schema imports do not track retry offsets and always return zero.
     */
    public long getRetryOffset() {
      return retryOffset;
    }
  }

  /**
   * Reads data SQL with bounded lexer lookahead. A bare CR, LF or CRLF outside a quoted token or
   * block comment also ends a statement. An incomplete statement or exhausted budget raises {@link
   * IncompleteStatementException} with the offset from which to retry.
   */
  public static void forEachDataStatement(Reader reader, Consumer<String> consumer)
      throws IOException {
    forEachSqlStatement(reader, true, consumer, MAX_DATA_LOOKAHEAD_CODE_POINTS);
  }

  /**
   * Reads semicolon-delimited schema SQL, preserving line breaks within DDL. Schema imports allow
   * long tokens such as column comments without the data import lookahead limit or retry tracking.
   */
  public static void forEachSchemaStatement(Reader reader, Consumer<String> consumer)
      throws IOException {
    forEachSqlStatement(reader, false, consumer, MAX_DATA_LOOKAHEAD_CODE_POINTS);
  }

  static void forEachSqlStatement(
      Reader reader, boolean lineDelimited, Consumer<String> consumer, int maxLookahead)
      throws IOException {
    try {
      new TableSqlStatementStream(reader, maxLookahead).forEachStatement(lineDelimited, consumer);
    } catch (RuntimeException e) {
      // UnbufferedCharStream wraps IOExceptions from the reader.
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause();
      }
      throw e;
    }
  }

  protected TableSqlStatementStream(Reader reader) {
    this(reader, MAX_DATA_LOOKAHEAD_CODE_POINTS);
  }

  private TableSqlStatementStream(Reader reader, int maxLookahead) {
    super(reader);
    this.maxLookahead = maxLookahead;
  }

  @Override
  protected int nextChar() throws IOException {
    // ANTLR keeps the current token in data[] while looking for its closing delimiter.
    // Check before it reads and grows that buffer, including when matching falls back at EOF.
    if (tokenLine != 0 && n >= maxLookahead) {
      throw new IncompleteStatementException(
          String.format(
              CliMessages
                  .EXCEPTION_SQL_LOOKAHEAD_AT_LINE_ARG_EXHAUSTED_THE_DATA_IMPORT_BUDGET_OF_ARG_CODE_POINTS_0DAE9C10,
              tokenLine,
              maxLookahead),
          retryOffset);
    }
    return super.nextChar();
  }

  // Stop at the first line ending so the caller can deliver a completed statement immediately.
  private boolean consumeDataWhitespace(RelationalSqlLexer lexer, StringBuilder sql)
      throws IOException {
    tokenLine = 0;
    int beforeWhitespace = sql.length();
    long start = consumedChars;
    int next = LA(1);
    while (next == ' ' || next == '\t') {
      if (beforeWhitespace != 0 && consumedChars - start < maxLookahead) {
        sql.append((char) next);
      }
      lexer.getInterpreter().consume(this);
      consumedChars++;
      currentCharIndex = 0;
      next = LA(1);
    }
    // Discard trailing padding at every statement boundary, regardless of its length.
    boolean lineEnd = next == '\r' || next == '\n';
    if (lineEnd || next == ';' || next == Token.EOF) {
      sql.setLength(beforeWhitespace);
    } else if (beforeWhitespace != 0 && consumedChars - start > maxLookahead) {
      throw new IncompleteStatementException(
          String.format(
              CliMessages
                  .EXCEPTION_INTERNAL_WHITESPACE_AT_LINE_ARG_EXCEEDS_THE_DATA_IMPORT_LIMIT_OF_ARG_CHARACTERS_68F9E9FE,
              lexer.getLine(),
              maxLookahead),
          retryOffset);
    }
    if (lineEnd) {
      lexer.getInterpreter().consume(this);
      if (next == '\r' && LA(1) != '\n') {
        lexer.setLine(lexer.getLine() + 1);
      }
      consumedChars++;
      currentCharIndex = 0;
    }
    return lineEnd;
  }

  private void trackDataToken(RelationalSqlLexer lexer, String text) {
    consumedChars += text.length();
    // ANTLR counts LF, including CRLF. Account for bare CR inside quotes and comments as well.
    for (int cr = text.indexOf('\r'); cr >= 0; cr = text.indexOf('\r', cr + 1)) {
      if (cr + 1 == text.length() || text.charAt(cr + 1) != '\n') {
        lexer.setLine(lexer.getLine() + 1);
      }
    }
  }

  protected void forEachStatement(boolean lineDelimited, Consumer<String> consumer)
      throws IOException {
    RelationalSqlLexer lexer = new RelationalSqlLexer(this);
    // Rebasing currentCharIndex is safe because tokens copy their text at emission and release()
    // compacts the input buffer (p = 0) before we change its origin.
    lexer.setTokenFactory(new CommonTokenFactory(true));
    StringBuilder sql = new StringBuilder();
    boolean hasStatement = false;
    while (true) {
      int first = LA(1);
      if (lineDelimited && (first == ' ' || first == '\t' || first == '\r' || first == '\n')) {
        // The grammar combines consecutive blank lines into one WS token. Consume those without
        // keeping a lexer mark over an arbitrarily long run of inter-statement padding.
        if (consumeDataWhitespace(lexer, sql)) {
          if (hasStatement) {
            consumer.accept(sql.toString());
          }
          retryOffset = consumedChars;
          sql.setLength(0);
          hasStatement = false;
        }
        continue;
      }
      tokenLine = lineDelimited ? lexer.getLine() : 0;
      Token token = lexer.nextToken();
      if (lineDelimited && token.getType() != Token.EOF) {
        trackDataToken(lexer, token.getText());
      }
      // A closed block comment is a single token. A slash followed by '*' means EOF
      // was reached without finding its closing delimiter.
      if (token.getType() == RelationalSqlLexer.SLASH && LA(1) == '*') {
        throw new IncompleteStatementException(
            String.format(
                CliMessages.EXCEPTION_UNTERMINATED_BLOCK_COMMENT_STARTING_AT_LINE_ARG_E08CEA95,
                token.getLine()),
            retryOffset);
      }
      boolean lineEnd =
          lineDelimited
              && token.getType() == RelationalSqlLexer.SIMPLE_COMMENT
              && (token.getText().indexOf('\n') >= 0 || token.getText().indexOf('\r') >= 0);
      if (lineEnd
          || token.getType() == RelationalSqlLexer.SEMICOLON
          || token.getType() == Token.EOF) {
        if (hasStatement) {
          if (lineEnd) {
            sql.append(token.getText());
          }
          consumer.accept(sql.toString());
        }
        if (token.getType() == Token.EOF) {
          return;
        }
        // nextToken() released its marks. Rebase ANTLR's int index but keep buffered lookahead.
        currentCharIndex = 0;
        retryOffset = consumedChars;
        sql.setLength(0);
        hasStatement = false;
      } else {
        String text = token.getText();
        // A matched string or identifier includes both quotes in a single token.
        if (token.getType() == RelationalSqlLexer.UNRECOGNIZED
            && ("'".equals(text) || "\"".equals(text) || "`".equals(text))) {
          throw new IncompleteStatementException(
              String.format(
                  CliMessages.EXCEPTION_UNTERMINATED_QUOTE_ARG_AT_LINE_ARG_D26DE017,
                  text,
                  token.getLine()),
              retryOffset);
        }
        sql.append(text);
        hasStatement |= token.getChannel() == Token.DEFAULT_CHANNEL;
      }
    }
  }
}
