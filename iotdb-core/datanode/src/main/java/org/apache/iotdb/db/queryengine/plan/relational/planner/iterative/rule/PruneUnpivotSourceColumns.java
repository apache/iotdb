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

package org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule;

import org.apache.iotdb.calc.plan.relational.utils.matching.Captures;
import org.apache.iotdb.calc.plan.relational.utils.matching.Pattern;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnpivotNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.Rule;

import java.util.HashSet;
import java.util.Set;

import static org.apache.iotdb.calc.plan.relational.utils.matching.Pattern.typeOf;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule.Util.restrictChildOutputs;

public class PruneUnpivotSourceColumns implements Rule<UnpivotNode> {
  private static final Pattern<UnpivotNode> PATTERN = typeOf(UnpivotNode.class);

  @Override
  public Pattern<UnpivotNode> getPattern() {
    return PATTERN;
  }

  @Override
  public Result apply(UnpivotNode node, Captures captures, Context context) {
    // All sources affect row multiplicity and null filtering, even when projecting just the name.
    Set<Symbol> required = new HashSet<>(node.getRetained());
    node.getSources().forEach(required::addAll);
    return restrictChildOutputs(context.getIdAllocator(), node, required)
        .map(Result::ofPlanNode)
        .orElse(Result.empty());
  }
}
