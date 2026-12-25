/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.relational.planner;

import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.udf.builtin.relational.TableBuiltinScalarFunction;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Field;

import org.apache.tsfile.read.common.type.Type;

import java.util.HashMap;
import java.util.Map;

import static java.util.Objects.requireNonNull;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class SymbolAllocator {

  public static final String GROUP_KEY_SUFFIX = "gid";

  public static final String SEPARATOR = "$";

  public static final String DATE_BIN_PREFIX =
      TableBuiltinScalarFunction.DATE_BIN.getFunctionName() + SEPARATOR;

  private final Map<Symbol, Type> symbolMap;
  private int nextId;

  public SymbolAllocator() {
    symbolMap = new HashMap<>();
  }

  public Symbol newSymbol(Symbol symbolHint) {
    return newSymbol(symbolHint, null);
  }

  public Symbol newSymbol(Symbol symbolHint, String suffix) {
    checkArgument(
        symbolMap.containsKey(symbolHint),
        DataNodeQueryMessages.EXCEPTION_SYMBOLHINT_NOT_IN_SYMBOLS_MAP_B0D67E43);
    return newSymbol(symbolHint.getName(), symbolMap.get(symbolHint), suffix);
  }

  public Symbol newSymbol(String symbolHint, Type type) {
    return newSymbol(symbolHint, type, null);
  }

  public Symbol newSymbol(String symbolHint, Type symbolType, String suffix) {
    requireNonNull(symbolHint, DataNodeQueryMessages.EXCEPTION_SYMBOLHINT_IS_NULL_CE874C40);
    requireNonNull(symbolType, DataNodeQueryMessages.EXCEPTION_TYPE_IS_NULL_16A3D3EB);

    if (suffix != null) {
      symbolHint = symbolHint + SEPARATOR + suffix;
    }

    Symbol symbol = new Symbol(symbolHint);
    while (symbolMap.putIfAbsent(symbol, symbolType) != null) {
      symbol = new Symbol(symbolHint + "_" + nextId());
    }

    return symbol;
  }

  public Symbol newSymbol(Expression expression, Type type) {
    return newSymbol(expression, type, null);
  }

  public Symbol newSymbol(Expression expression, Type type, String suffix) {
    String nameHint = "expr";
    if (expression instanceof Identifier) {
      nameHint = ((Identifier) expression).getValue();
    } else if (expression instanceof FunctionCall) {
      nameHint = ((FunctionCall) expression).getName().getSuffix();
    } else if (expression instanceof SymbolReference) {
      nameHint = ((SymbolReference) expression).getName();
    }
    /*else if (expression instanceof GroupingOperation) {
      nameHint = "grouping";
    }*/

    return newSymbol(nameHint, type, suffix);
  }

  public Symbol newSymbol(Field field) {
    String symbolHint = field.getName().orElse("field");
    return newSymbol(symbolHint, field.getType());
  }

  public TypeProvider getTypes() {
    return TypeProvider.viewOf(symbolMap);
  }

  /** Overwrites the type of an existing symbol, e.g. when VariantTypeRefiner re-infers it. */
  public void setType(Symbol symbol, Type type) {
    requireNonNull(symbol, DataNodeQueryMessages.EXCEPTION_SYMBOLHINT_IS_NULL_CE874C40);
    requireNonNull(type, DataNodeQueryMessages.EXCEPTION_TYPE_IS_NULL_16A3D3EB);
    checkArgument(
        symbolMap.containsKey(symbol),
        DataNodeQueryMessages.EXCEPTION_SYMBOLHINT_NOT_IN_SYMBOLS_MAP_B0D67E43);
    symbolMap.put(symbol, type);
  }

  private int nextId() {
    return nextId++;
  }
}
