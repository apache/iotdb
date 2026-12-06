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

public class TableSqlStatementStream extends UnbufferedCharStream {
  public static void forEachSqlStatement(
      Reader reader, boolean lineDelimited, Consumer<String> consumer) throws IOException {
    try {
      new TableSqlStatementStream(reader).forEachStatement(lineDelimited, consumer);
    } catch (RuntimeException e) {
      // UnbufferedCharStream wraps IOExceptions from the reader.
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause();
      }
      throw e;
    }
  }

  protected TableSqlStatementStream(Reader reader) {
    super(reader);
  }

  protected void forEachStatement(boolean lineDelimited, Consumer<String> consumer)
      throws IOException {
    RelationalSqlLexer lexer = new RelationalSqlLexer(this);
    // Copy token text before the streaming lexer releases its input buffer.
    lexer.setTokenFactory(new CommonTokenFactory(true));
    StringBuilder sql = new StringBuilder();
    boolean hasStatement = false;
    while (true) {
      Token token = lexer.nextToken();
      // A closed block comment is a single token. A slash followed by '*' means EOF
      // was reached without finding its closing delimiter.
      if (!lineDelimited && token.getType() == RelationalSqlLexer.SLASH && LA(1) == '*') {
        throw new IOException(
            String.format(
                CliMessages.EXCEPTION_UNTERMINATED_BLOCK_COMMENT_STARTING_AT_LINE_ARG_E08CEA95,
                token.getLine()));
      }
      boolean lineEnd =
          lineDelimited
              && (token.getType() == RelationalSqlLexer.WS
                  || token.getType() == RelationalSqlLexer.SIMPLE_COMMENT)
              && (token.getText().indexOf('\n') >= 0 || token.getText().indexOf('\r') >= 0);
      if (lineEnd
          || token.getType() == RelationalSqlLexer.SEMICOLON
          || token.getType() == Token.EOF) {
        if (hasStatement) {
          if (lineEnd && token.getType() == RelationalSqlLexer.SIMPLE_COMMENT) {
            sql.append(token.getText());
          }
          consumer.accept(sql.toString());
        }
        if (token.getType() == Token.EOF) {
          return;
        }
        // nextToken() released its marks. Rebase ANTLR's int index but keep buffered lookahead.
        currentCharIndex = 0;
        sql.setLength(0);
        hasStatement = false;
      } else {
        String text = token.getText();
        // A matched string or identifier includes both quotes in a single token.
        if (!lineDelimited
            && token.getType() == RelationalSqlLexer.UNRECOGNIZED
            && ("'".equals(text) || "\"".equals(text) || "`".equals(text))) {
          throw new IOException(
              String.format(
                  CliMessages.EXCEPTION_UNTERMINATED_QUOTE_ARG_AT_LINE_ARG_D26DE017,
                  text,
                  token.getLine()));
        }
        sql.append(text);
        hasStatement |= token.getChannel() == Token.DEFAULT_CHANNEL;
      }
    }
  }
}
