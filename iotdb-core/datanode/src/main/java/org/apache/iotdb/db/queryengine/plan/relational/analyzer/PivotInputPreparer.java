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

package org.apache.iotdb.db.queryengine.plan.relational.analyzer;

import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.analyzer.NodeRef;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Parameter;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.PivotRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.With;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;

import java.util.List;
import java.util.Map;

/** Discover values only after the dynamic PIVOT input and referenced fields have been resolved. */
@FunctionalInterface
public interface PivotInputPreparer {
  PivotInputPreparer NOOP =
      (pivot, with, projection, inputType, context, session, parameters, lookup) -> {};

  void prepare(
      PivotRelation pivot,
      With with,
      List<Integer> projection,
      RelationType inputType,
      MPPQueryContext context,
      SessionInfo session,
      List<Expression> parameters,
      Map<NodeRef<Parameter>, Expression> lookup);
}
