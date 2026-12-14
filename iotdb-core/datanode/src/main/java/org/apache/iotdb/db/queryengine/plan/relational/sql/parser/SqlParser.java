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

package org.apache.iotdb.db.queryengine.plan.relational.sql.parser;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DataType;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NodeLocation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.parser.CaseInsensitiveStream;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.parser.ParsingException;
import org.apache.iotdb.commons.service.metric.PerformanceOverviewMetrics;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.relational.grammar.sql.RelationalSqlBaseListener;
import org.apache.iotdb.db.relational.grammar.sql.RelationalSqlLexer;
import org.apache.iotdb.db.relational.grammar.sql.RelationalSqlParser;

import org.antlr.v4.runtime.ANTLRErrorListener;
import org.antlr.v4.runtime.BailErrorStrategy;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonToken;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.DefaultErrorStrategy;
import org.antlr.v4.runtime.InputMismatchException;
import org.antlr.v4.runtime.Parser;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.Pair;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.antlr.v4.runtime.tree.TerminalNode;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

public class SqlParser {

  private static final PerformanceOverviewMetrics PERFORMANCE_OVERVIEW_METRICS =
      PerformanceOverviewMetrics.getInstance();

  private static final ANTLRErrorListener LEXER_ERROR_LISTENER =
      new BaseErrorListener() {
        @Override
        public void syntaxError(
            Recognizer<?, ?> recognizer,
            Object offendingSymbol,
            int line,
            int charPositionInLine,
            String message,
            RecognitionException e) {
          throw new ParsingException(message, e, line, charPositionInLine + 1);
        }
      };
  private static final BiConsumer<RelationalSqlLexer, RelationalSqlParser>
      DEFAULT_PARSER_INITIALIZER = (RelationalSqlLexer lexer, RelationalSqlParser parser) -> {};

  private static final ErrorHandler PARSER_ERROR_HANDLER =
      ErrorHandler.builder()
          .specialRule(RelationalSqlParser.RULE_expression, "<expression>")
          .specialRule(RelationalSqlParser.RULE_booleanExpression, "<expression>")
          .specialRule(RelationalSqlParser.RULE_valueExpression, "<expression>")
          .specialRule(RelationalSqlParser.RULE_primaryExpression, "<expression>")
          .specialRule(RelationalSqlParser.RULE_predicate, "<predicate>")
          .specialRule(RelationalSqlParser.RULE_identifier, "<identifier>")
          .specialRule(RelationalSqlParser.RULE_string, "<string>")
          .specialRule(RelationalSqlParser.RULE_query, "<query>")
          .specialRule(RelationalSqlParser.RULE_type, "<type>")
          .specialToken(RelationalSqlParser.INTEGER_VALUE, "<integer>")
          .build();

  private final BiConsumer<RelationalSqlLexer, RelationalSqlParser> initializer;

  public SqlParser() {
    this(DEFAULT_PARSER_INITIALIZER);
  }

  public SqlParser(BiConsumer<RelationalSqlLexer, RelationalSqlParser> initializer) {
    this.initializer =
        requireNonNull(initializer, DataNodeQueryMessages.EXCEPTION_INITIALIZER_IS_NULL_2EEC3764);
  }

  public Statement createStatement(String sql, ZoneId zoneId, IClientSession clientSession) {
    return (Statement)
        invokeParser("statement", sql, RelationalSqlParser::singleStatement, zoneId, clientSession);
  }

  public Query createQueryStatement(
      String sql, ZoneId zoneId, IClientSession clientSession, String nonQueryErrorMessage) {
    Node node =
        invokeParser(
            "statement",
            sql,
            Optional.empty(),
            RelationalSqlParser::singleStatement,
            zoneId,
            clientSession,
            tree -> {
              RelationalSqlParser.SingleStatementContext singleStatement =
                  (RelationalSqlParser.SingleStatementContext) tree;
              if (!(singleStatement.statement().queryStatement()
                  instanceof RelationalSqlParser.StatementDefaultContext)) {
                throw new SemanticException(nonQueryErrorMessage);
              }
            });
    if (!(node instanceof Query)) {
      throw new SemanticException(nonQueryErrorMessage);
    }
    return (Query) node;
  }

  public Statement createStatement(
      String sql, NodeLocation location, ZoneId zoneId, IClientSession clientSession) {
    return (Statement)
        invokeParser(
            "statement",
            sql,
            Optional.ofNullable(location),
            RelationalSqlParser::singleStatement,
            zoneId,
            clientSession);
  }

  public Expression createExpression(String expression, ZoneId zoneId) {
    return (Expression)
        invokeParser(
            "expression", expression, RelationalSqlParser::standaloneExpression, zoneId, null);
  }

  public DataType createType(String expression, ZoneId zoneId) {
    return (DataType)
        invokeParser("type", expression, RelationalSqlParser::standaloneType, zoneId, null);
  }

  private Node invokeParser(
      String name,
      String sql,
      Function<RelationalSqlParser, ParserRuleContext> parseFunction,
      ZoneId zoneId,
      IClientSession clientSession) {
    return invokeParser(name, sql, Optional.empty(), parseFunction, zoneId, clientSession);
  }

  private Node invokeParser(
      String name,
      String sql,
      Optional<NodeLocation> location,
      Function<RelationalSqlParser, ParserRuleContext> parseFunction,
      ZoneId zoneId,
      IClientSession clientSession) {
    return invokeParser(name, sql, location, parseFunction, zoneId, clientSession, null);
  }

  private Node invokeParser(
      String name,
      String sql,
      Optional<NodeLocation> location,
      Function<RelationalSqlParser, ParserRuleContext> parseFunction,
      ZoneId zoneId,
      IClientSession clientSession,
      Consumer<ParserRuleContext> postParseValidator) {
    long startTime = System.nanoTime();
    try {
      RelationalSqlLexer lexer =
          new RelationalSqlLexer(new CaseInsensitiveStream(CharStreams.fromString(sql)));
      CommonTokenStream tokenStream = new CommonTokenStream(lexer);
      RelationalSqlParser parser = new RelationalSqlParser(tokenStream);
      initializer.accept(lexer, parser);

      // Override the default error strategy to not attempt inserting or deleting a token.
      // Otherwise, it messes up error reporting
      DefaultErrorStrategy reportingErrorStrategy =
          new DefaultErrorStrategy() {
            @Override
            public Token recoverInline(Parser recognizer) throws RecognitionException {
              if (nextTokensContext == null) {
                throw new InputMismatchException(recognizer);
              }
              throw new InputMismatchException(recognizer, nextTokensState, nextTokensContext);
            }
          };
      // Any error in the SLL stage falls back to the LL stage, which reports it with the strategy
      // above, so the SLL stage needs no recovery; BailErrorStrategy also skips the per-rule sync()
      // checks.
      parser.setErrorHandler(new BailErrorStrategy());

      parser.addParseListener(new PostProcessor(Arrays.asList(parser.getRuleNames()), parser));

      lexer.removeErrorListeners();
      lexer.addErrorListener(LEXER_ERROR_LISTENER);

      parser.removeErrorListeners();
      parser.addErrorListener(PARSER_ERROR_HANDLER);

      ParserRuleContext tree;
      try {
        try {
          // first, try parsing with potentially faster SLL mode
          parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
          tree = parseFunction.apply(parser);
        } catch (ParsingException | ParseCancellationException ex) {
          // if we fail, parse with LL mode
          tokenStream.seek(0); // rewind input stream
          parser.reset();
          parser.setErrorHandler(reportingErrorStrategy);

          parser.getInterpreter().setPredictionMode(PredictionMode.LL);
          tree = parseFunction.apply(parser);
        }
      } catch (ParsingException e) {
        location.ifPresent(
            statementLocation -> {
              int line = statementLocation.getLineNumber();
              int column = statementLocation.getColumnNumber();
              throw new ParsingException(
                  e.getErrorMessage(),
                  (RecognitionException) e.getCause(),
                  e.getLineNumber() + line - 1,
                  e.getColumnNumber() + (line == 1 ? column : 0));
            });
        throw e;
      }

      if (postParseValidator != null) {
        postParseValidator.accept(tree);
      }

      return new AstBuilder(location.orElse(null), zoneId, clientSession).visit(tree);
    } catch (StackOverflowError e) {
      throw new ParsingException(
          name + DataNodeQueryMessages.IS_TOO_LARGE_STACK_OVERFLOW_WHILE_PARSING);
    } finally {
      PERFORMANCE_OVERVIEW_METRICS.recordParseCost(System.nanoTime() - startTime);
    }
  }

  private static class PostProcessor extends RelationalSqlBaseListener {
    private final List<String> ruleNames;
    private final RelationalSqlParser parser;

    public PostProcessor(List<String> ruleNames, RelationalSqlParser parser) {
      this.ruleNames = ruleNames;
      this.parser = parser;
    }

    @Override
    public void exitQuotedIdentifier(RelationalSqlParser.QuotedIdentifierContext context) {
      Token token = context.QUOTED_IDENTIFIER().getSymbol();
      if (token.getText().length() == 2) { // empty identifier
        throw new ParsingException(
            DataNodeQueryMessages
                .QUERY_EXCEPTION_ZERO_LENGTH_DELIMITED_IDENTIFIER_NOT_ALLOWED_00C9ADEC,
            null,
            token.getLine(),
            token.getCharPositionInLine() + 1);
      }
    }

    @Override
    public void exitBackQuotedIdentifier(RelationalSqlParser.BackQuotedIdentifierContext context) {
      Token token = context.BACKQUOTED_IDENTIFIER().getSymbol();
      throw new ParsingException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_BACKQUOTED_IDENTIFIERS_ARE_NOT_SUPPORTED_USE_DOUBLE_QUOTES_78BC7EE3,
          null,
          token.getLine(),
          token.getCharPositionInLine() + 1);
    }

    //    @Override
    //    public void exitDigitIdentifier(RelationalSqlParser.DigitIdentifierContext context) {
    //      Token token = context.DIGIT_IDENTIFIER().getSymbol();
    //      throw new ParsingException(
    //          "identifiers must not start with a digit; surround the identifier with double
    // quotes",
    //          null,
    //          token.getLine(),
    //          token.getCharPositionInLine() + 1);
    //    }

    @Override
    public void exitNonReserved(RelationalSqlParser.NonReservedContext context) {
      // we can't modify the tree during rule enter/exit event handling unless we're dealing with a
      // terminal.
      // Otherwise, ANTLR gets confused and fires spurious notifications.
      if (!(context.getChild(0) instanceof TerminalNode)) {
        int rule = ((ParserRuleContext) context.getChild(0)).getRuleIndex();
        throw new AssertionError(
            DataNodeQueryMessages.NON_RESERVED_CAN_ONLY_CONTAIN_TOKENS_FOUND_NESTED_RULE
                + ruleNames.get(rule));
      }

      // replace nonReserved words with IDENT tokens
      context.getParent().removeLastChild();

      Token token = (Token) context.getChild(0).getPayload();
      Token newToken =
          new CommonToken(
              new Pair<>(token.getTokenSource(), token.getInputStream()),
              RelationalSqlLexer.IDENTIFIER,
              token.getChannel(),
              token.getStartIndex(),
              token.getStopIndex());

      context.getParent().addChild(parser.createTerminalNode(context.getParent(), newToken));
    }
  }
}
