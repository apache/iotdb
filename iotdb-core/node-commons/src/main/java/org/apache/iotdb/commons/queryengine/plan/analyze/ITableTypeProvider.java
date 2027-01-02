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

package org.apache.iotdb.commons.queryengine.plan.analyze;

import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;

import org.apache.tsfile.read.common.type.Type;

import java.util.Map;

public interface ITableTypeProvider {
  Type getTableModelType(Symbol symbol);

  boolean isSymbolExist(Symbol symbol);

  void putTableModelType(Symbol symbol, Type type);

  Map<Symbol, Type> allTableModelTypes();

  /**
   * Whether the symbol's physical column is a variant column (row-level types preserved), even
   * though its declared type may be the refined superType.
   */
  default boolean isVariantColumnSymbol(Symbol symbol) {
    return false;
  }
}
