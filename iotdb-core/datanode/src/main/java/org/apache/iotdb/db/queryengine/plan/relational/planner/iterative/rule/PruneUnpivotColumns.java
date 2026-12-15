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

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnpivotNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.apache.iotdb.calc.plan.relational.utils.matching.Pattern.typeOf;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule.Util.restrictOutputs;

public class PruneUnpivotColumns extends ProjectOffPushDownRule<UnpivotNode> {
  public PruneUnpivotColumns() {
    super(typeOf(UnpivotNode.class));
  }

  @Override
  protected Optional<PlanNode> pushDownProjectOff(
      Context context, UnpivotNode node, Set<Symbol> referencedOutputs) {
    List<Symbol> retained =
        node.getRetained().stream().filter(referencedOutputs::contains).toList();
    // All sources affect row multiplicity and null filtering, even when projecting just the name.
    Set<Symbol> required = new HashSet<>(retained);
    node.getSources().forEach(required::addAll);
    Optional<PlanNode> child = restrictOutputs(context.getIdAllocator(), node.getChild(), required);
    if (retained.size() == node.getRetained().size() && child.isEmpty()) {
      return Optional.empty();
    }
    List<Symbol> outputs = new ArrayList<>(retained);
    outputs.addAll(
        node.getOutputSymbols().subList(node.getRetained().size(), node.getOutputSymbols().size()));
    return Optional.of(
        new UnpivotNode(
            node.getPlanNodeId(),
            child.orElse(node.getChild()),
            retained,
            node.getSources(),
            node.getNames(),
            outputs,
            node.isIncludeNulls()));
  }
}
