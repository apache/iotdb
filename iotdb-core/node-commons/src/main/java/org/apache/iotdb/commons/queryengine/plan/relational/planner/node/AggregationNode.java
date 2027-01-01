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

package org.apache.iotdb.commons.queryengine.plan.relational.planner.node;

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.plan.expression.multi.FunctionType;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.ICoreQueryPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.IPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.process.SingleChildProcessNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.ratis.thirdparty.com.google.common.collect.Iterables;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class AggregationNode extends SingleChildProcessNode {
  private final Map<Symbol, Aggregation> aggregations;
  private final GroupingSetDescriptor groupingSets;
  // indicate the pre sorted columns of GroupingKeys
  private List<Symbol> preGroupedSymbols;
  private final Step step;
  private final Optional<Symbol> hashSymbol;
  private final Optional<Symbol> groupIdSymbol;
  // Materialized grouping keys: input grouping key symbol -> output symbol exposed to the
  // operators above this node. Only a VARIANT grouping key materialized to its refined superType
  // has an entry (the raw input symbol stays a variant column below the node); empty otherwise.
  private final Map<Symbol, Symbol> groupingKeysMapping;
  private final List<Symbol> outputs;

  public static AggregationNode singleAggregation(
      PlanNodeId id,
      PlanNode source,
      Map<Symbol, Aggregation> aggregations,
      GroupingSetDescriptor groupingSets) {
    return new AggregationNode(
        id,
        source,
        aggregations,
        groupingSets,
        ImmutableList.of(),
        Step.SINGLE,
        Optional.empty(),
        Optional.empty());
  }

  public AggregationNode(
      PlanNodeId id,
      PlanNode source,
      Map<Symbol, Aggregation> aggregations,
      GroupingSetDescriptor groupingSets,
      List<Symbol> preGroupedSymbols,
      Step step,
      Optional<Symbol> hashSymbol,
      Optional<Symbol> groupIdSymbol) {
    this(
        id,
        source,
        aggregations,
        groupingSets,
        preGroupedSymbols,
        step,
        hashSymbol,
        groupIdSymbol,
        ImmutableMap.of());
  }

  public AggregationNode(
      PlanNodeId id,
      PlanNode source,
      Map<Symbol, Aggregation> aggregations,
      GroupingSetDescriptor groupingSets,
      List<Symbol> preGroupedSymbols,
      Step step,
      Optional<Symbol> hashSymbol,
      Optional<Symbol> groupIdSymbol,
      Map<Symbol, Symbol> groupingKeysMapping) {
    super(id);
    this.child = source;
    this.aggregations =
        ImmutableMap.copyOf(
            requireNonNull(aggregations, QueryMessages.EXCEPTION_AGGREGATIONS_IS_NULL_CFE9CD2E));
    aggregations.values().forEach(aggregation -> aggregation.verifyArguments(step));

    requireNonNull(groupingSets, QueryMessages.EXCEPTION_GROUPINGSETS_IS_NULL_8EE6D9BF);
    groupIdSymbol.ifPresent(
        symbol ->
            checkArgument(
                groupingSets.getGroupingKeys().contains(symbol),
                QueryMessages.EXCEPTION_GROUPING_COLUMNS_DOES_NOT_CONTAIN_GROUPID_COLUMN_83976C83));
    this.groupingSets = groupingSets;

    this.groupIdSymbol = requireNonNull(groupIdSymbol);

    boolean noOrderBy =
        aggregations.values().stream()
            .map(Aggregation::getOrderingScheme)
            .noneMatch(Optional::isPresent);
    checkArgument(
        noOrderBy || step == Step.SINGLE,
        QueryMessages.EXCEPTION_ORDER_BY_DOES_NOT_SUPPORT_DISTRIBUTED_AGGREGATION_05109B26);

    this.step = step;
    this.hashSymbol = hashSymbol;

    requireNonNull(preGroupedSymbols, QueryMessages.EXCEPTION_PREGROUPEDSYMBOLS_IS_NULL_DC24FF7B);
    checkArgument(
        preGroupedSymbols.isEmpty()
            || groupingSets.getGroupingKeys().containsAll(preGroupedSymbols),
        QueryMessages
            .EXCEPTION_PRE_MINUS_GROUPED_SYMBOLS_MUST_BE_A_SUBSET_OF_THE_GROUPING_KEYS_AFC6C33D);
    this.preGroupedSymbols = ImmutableList.copyOf(preGroupedSymbols);

    this.groupingKeysMapping =
        ImmutableMap.copyOf(
            requireNonNull(
                groupingKeysMapping, QueryMessages.EXCEPTION_GROUPINGKEYSMAPPING_IS_NULL_F65FFE60));
    checkArgument(
        groupingSets.getGroupingKeys().containsAll(this.groupingKeysMapping.keySet()),
        QueryMessages
            .EXCEPTION_GROUPINGKEYSMAPPING_CONTAINS_SYMBOLS_THAT_ARE_NOT_GROUPING_KEYS_ARG_A8C05603,
        this.groupingKeysMapping.keySet());

    ImmutableList.Builder<Symbol> outputs = ImmutableList.builder();
    outputs.addAll(getOutputGroupingKeys());
    hashSymbol.ifPresent(outputs::add);
    outputs.addAll(aggregations.keySet());

    this.outputs = outputs.build();
  }

  public List<Symbol> getGroupingKeys() {
    return groupingSets.getGroupingKeys();
  }

  public Map<Symbol, Symbol> getGroupingKeysMapping() {
    return groupingKeysMapping;
  }

  /**
   * Output symbols of the grouping keys: the input grouping key itself unless it is materialized to
   * a new symbol by {@link #groupingKeysMapping}.
   */
  public List<Symbol> getOutputGroupingKeys() {
    List<Symbol> groupingKeys = groupingSets.getGroupingKeys();
    if (groupingKeysMapping.isEmpty()) {
      return groupingKeys;
    }
    ImmutableList.Builder<Symbol> builder =
        ImmutableList.builderWithExpectedSize(groupingKeys.size());
    for (Symbol groupingKey : groupingKeys) {
      builder.add(groupingKeysMapping.getOrDefault(groupingKey, groupingKey));
    }
    return builder.build();
  }

  public GroupingSetDescriptor getGroupingSets() {
    return groupingSets;
  }

  public void setPreGroupedSymbols(List<Symbol> preGroupedSymbols) {
    this.preGroupedSymbols = preGroupedSymbols;
  }

  /**
   * @return true if the aggregation collapses all rows into a single global group (e.g., as a
   *     result of a GROUP BY () query). Otherwise, false.
   */
  public boolean hasSingleGlobalAggregation() {
    return hasEmptyGroupingSet() && getGroupingSetCount() == 1;
  }

  /**
   * @return whether this node should produce default output in case of no input pages. For example
   *     for query:
   *     <p>SELECT count(*) FROM nation WHERE nationkey < 0
   *     <p>A default output of "0" is expected to be produced by FINAL aggregation operator.
   */
  public boolean hasDefaultOutput() {
    return hasEmptyGroupingSet() && (step.isOutputPartial() || step == Step.SINGLE);
  }

  public boolean hasEmptyGroupingSet() {
    return !groupingSets.getGlobalGroupingSets().isEmpty();
  }

  public boolean hasNonEmptyGroupingSet() {
    return groupingSets.getGroupingSetCount() > groupingSets.getGlobalGroupingSets().size();
  }

  @Override
  public PlanNode clone() {
    return new AggregationNode(
        id,
        null,
        aggregations,
        groupingSets,
        preGroupedSymbols,
        step,
        hashSymbol,
        groupIdSymbol,
        groupingKeysMapping);
  }

  @Override
  public List<String> getOutputColumnNames() {
    throw new UnsupportedOperationException();
  }

  @Override
  public List<Symbol> getOutputSymbols() {
    return outputs;
  }

  public Map<Symbol, Aggregation> getAggregations() {
    return aggregations;
  }

  public List<Symbol> getPreGroupedSymbols() {
    return preGroupedSymbols;
  }

  public int getGroupingSetCount() {
    return groupingSets.getGroupingSetCount();
  }

  public Set<Integer> getGlobalGroupingSets() {
    return groupingSets.getGlobalGroupingSets();
  }

  public Optional<Symbol> getHashSymbol() {
    return hashSymbol;
  }

  public Optional<Symbol> getGroupIdSymbol() {
    return groupIdSymbol;
  }

  public Step getStep() {
    return this.step;
  }

  public boolean hasOrderings() {
    return aggregations.values().stream()
        .map(Aggregation::getOrderingScheme)
        .anyMatch(Optional::isPresent);
  }

  @Override
  public <R, C> R accept(IPlanVisitor<R, C> visitor, C context) {
    return ((ICoreQueryPlanVisitor<R, C>) visitor).visitAggregation(this, context);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    AggregationNode that = (AggregationNode) o;
    return Objects.equals(aggregations, that.aggregations)
        && Objects.equals(groupingSets, that.groupingSets)
        && Objects.equals(step, that.step)
        && Objects.equals(hashSymbol, that.hashSymbol)
        && Objects.equals(groupIdSymbol, that.groupIdSymbol)
        && Objects.equals(groupingKeysMapping, that.groupingKeysMapping);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        super.hashCode(),
        aggregations,
        groupingSets,
        step,
        hashSymbol,
        groupIdSymbol,
        groupingKeysMapping);
  }

  @Override
  protected void serializeAttributes(ByteBuffer byteBuffer) {
    PlanNodeType.TABLE_AGGREGATION_NODE.serialize(byteBuffer);
    ReadWriteIOUtils.write(aggregations.size(), byteBuffer);
    aggregations.forEach(
        (k, v) -> {
          Symbol.serialize(k, byteBuffer);
          v.serialize(byteBuffer);
        });
    groupingSets.serialize(byteBuffer);
    ReadWriteIOUtils.write(preGroupedSymbols.size(), byteBuffer);
    for (Symbol preGroupedSymbol : preGroupedSymbols) {
      Symbol.serialize(preGroupedSymbol, byteBuffer);
    }
    step.serialize(byteBuffer);
    ReadWriteIOUtils.write(hashSymbol.isPresent(), byteBuffer);
    if (hashSymbol.isPresent()) {
      Symbol.serialize(hashSymbol.get(), byteBuffer);
    }
    ReadWriteIOUtils.write(groupIdSymbol.isPresent(), byteBuffer);
    if (groupIdSymbol.isPresent()) {
      Symbol.serialize(groupIdSymbol.get(), byteBuffer);
    }
    serializeGroupingKeysMapping(byteBuffer);
  }

  /**
   * Leading int of the optional grouping key mapping extension ("GRKM", negative so it cannot be
   * confused with the plan node id string length that follows). The extension is written only when
   * a grouping key is materialized, so ordinary queries keep the pre-extension byte layout and stay
   * readable by older nodes during a rolling upgrade; an older reader that does not know the
   * extension can only see it for VARIANT queries, which it does not support anyway.
   */
  private static final int GROUPING_KEYS_MAPPING_MARKER = 0x80000000 | 0x47524B4D;

  private void serializeGroupingKeysMapping(ByteBuffer byteBuffer) {
    if (groupingKeysMapping.isEmpty()) {
      return;
    }
    ReadWriteIOUtils.write(GROUPING_KEYS_MAPPING_MARKER, byteBuffer);
    ReadWriteIOUtils.write(groupingKeysMapping.size(), byteBuffer);
    groupingKeysMapping.forEach(
        (inputKey, outputKey) -> {
          Symbol.serialize(inputKey, byteBuffer);
          Symbol.serialize(outputKey, byteBuffer);
        });
  }

  private void serializeGroupingKeysMapping(DataOutputStream stream) throws IOException {
    if (groupingKeysMapping.isEmpty()) {
      return;
    }
    ReadWriteIOUtils.write(GROUPING_KEYS_MAPPING_MARKER, stream);
    ReadWriteIOUtils.write(groupingKeysMapping.size(), stream);
    for (Map.Entry<Symbol, Symbol> entry : groupingKeysMapping.entrySet()) {
      Symbol.serialize(entry.getKey(), stream);
      Symbol.serialize(entry.getValue(), stream);
    }
  }

  @Override
  protected void serializeAttributes(DataOutputStream stream) throws IOException {
    PlanNodeType.TABLE_AGGREGATION_NODE.serialize(stream);
    ReadWriteIOUtils.write(aggregations.size(), stream);
    for (Map.Entry<Symbol, Aggregation> aggregation : aggregations.entrySet()) {
      Symbol.serialize(aggregation.getKey(), stream);
      aggregation.getValue().serialize(stream);
    }
    groupingSets.serialize(stream);
    ReadWriteIOUtils.write(preGroupedSymbols.size(), stream);
    for (Symbol preGroupedSymbol : preGroupedSymbols) {
      Symbol.serialize(preGroupedSymbol, stream);
    }
    step.serialize(stream);
    ReadWriteIOUtils.write(hashSymbol.isPresent(), stream);
    if (hashSymbol.isPresent()) {
      Symbol.serialize(hashSymbol.get(), stream);
    }
    ReadWriteIOUtils.write(groupIdSymbol.isPresent(), stream);
    if (groupIdSymbol.isPresent()) {
      Symbol.serialize(groupIdSymbol.get(), stream);
    }
    serializeGroupingKeysMapping(stream);
  }

  public static AggregationNode deserialize(ByteBuffer byteBuffer) {
    int size = ReadWriteIOUtils.readInt(byteBuffer);
    final Map<Symbol, Aggregation> aggregations = new LinkedHashMap<>(size);
    while (size-- > 0) {
      aggregations.put(Symbol.deserialize(byteBuffer), Aggregation.deserialize(byteBuffer));
    }
    GroupingSetDescriptor groupingSetDescriptor = GroupingSetDescriptor.deserialize(byteBuffer);
    size = ReadWriteIOUtils.readInt(byteBuffer);
    List<Symbol> preGroupedSymbols = new ArrayList<>(size);
    while (size-- > 0) {
      preGroupedSymbols.add(Symbol.deserialize(byteBuffer));
    }
    Step step = Step.deserialize(byteBuffer);
    Optional<Symbol> hashSymbol = Optional.empty();
    if (ReadWriteIOUtils.readBool(byteBuffer)) {
      hashSymbol = Optional.of(Symbol.deserialize(byteBuffer));
    }
    Optional<Symbol> groupIdSymbol = Optional.empty();
    if (ReadWriteIOUtils.readBool(byteBuffer)) {
      groupIdSymbol = Optional.of(Symbol.deserialize(byteBuffer));
    }
    Map<Symbol, Symbol> groupingKeysMapping = new HashMap<>();
    int position = byteBuffer.position();
    if (byteBuffer.remaining() >= Integer.BYTES
        && byteBuffer.getInt(position) == GROUPING_KEYS_MAPPING_MARKER) {
      byteBuffer.position(position + Integer.BYTES);
      int keyCount = ReadWriteIOUtils.readInt(byteBuffer);
      while (keyCount-- > 0) {
        groupingKeysMapping.put(Symbol.deserialize(byteBuffer), Symbol.deserialize(byteBuffer));
      }
    }
    PlanNodeId planNodeId = PlanNodeId.deserialize(byteBuffer);
    return new AggregationNode(
        planNodeId,
        null,
        aggregations,
        groupingSetDescriptor,
        preGroupedSymbols,
        step,
        hashSymbol,
        groupIdSymbol,
        groupingKeysMapping);
  }

  @Override
  public PlanNode replaceChildren(List<PlanNode> newChildren) {
    return builderFrom(this).setSource(Iterables.getOnlyElement(newChildren)).build();
  }

  public boolean producesDistinctRows() {
    return aggregations.isEmpty()
        && !groupingSets.getGroupingKeys().isEmpty()
        && outputs.size() == groupingSets.getGroupingKeys().size();
  }

  public boolean isStreamable() {
    return !preGroupedSymbols.isEmpty()
        && groupingSets.getGroupingSetCount() == 1
        && groupingSets.getGlobalGroupingSets().isEmpty();
  }

  public static GroupingSetDescriptor globalAggregation() {
    return singleGroupingSet(ImmutableList.of());
  }

  public static GroupingSetDescriptor singleGroupingSet(List<Symbol> groupingKeys) {
    Set<Integer> globalGroupingSets;
    if (groupingKeys.isEmpty()) {
      globalGroupingSets = ImmutableSet.of(0);
    } else {
      globalGroupingSets = ImmutableSet.of();
    }

    return new GroupingSetDescriptor(groupingKeys, 1, globalGroupingSets);
  }

  public static GroupingSetDescriptor groupingSets(
      List<Symbol> groupingKeys, int groupingSetCount, Set<Integer> globalGroupingSets) {
    return new GroupingSetDescriptor(groupingKeys, groupingSetCount, globalGroupingSets);
  }

  public static class GroupingSetDescriptor {
    private final List<Symbol> groupingKeys;
    private final int groupingSetCount;
    private final Set<Integer> globalGroupingSets;

    public GroupingSetDescriptor(
        List<Symbol> groupingKeys, int groupingSetCount, Set<Integer> globalGroupingSets) {
      requireNonNull(
          globalGroupingSets, QueryMessages.EXCEPTION_GLOBALGROUPINGSETS_IS_NULL_5B175B47);
      checkArgument(
          groupingSetCount > 0,
          QueryMessages.EXCEPTION_GROUPING_SET_COUNT_MUST_BE_LARGER_THAN_0_06FE609E);
      checkArgument(
          globalGroupingSets.size() <= groupingSetCount,
          QueryMessages
              .EXCEPTION_LIST_OF_EMPTY_GLOBAL_GROUPING_SETS_MUST_BE_NO_LARGER_THAN_GROUPING_SET_COUNT_12DAD147);
      requireNonNull(groupingKeys, QueryMessages.EXCEPTION_GROUPINGKEYS_IS_NULL_90D11F0C);
      if (groupingKeys.isEmpty()) {
        checkArgument(
            !globalGroupingSets.isEmpty(),
            QueryMessages
                .EXCEPTION_NO_GROUPING_KEYS_IMPLIES_AT_LEAST_ONE_GLOBAL_GROUPING_SET_COMMA_BUT_NONE_PROVIDE_F099B6D2);
      }

      this.groupingKeys = ImmutableList.copyOf(groupingKeys);
      this.groupingSetCount = groupingSetCount;
      this.globalGroupingSets = ImmutableSet.copyOf(globalGroupingSets);
    }

    public List<Symbol> getGroupingKeys() {
      return groupingKeys;
    }

    public int getGroupingSetCount() {
      return groupingSetCount;
    }

    public Set<Integer> getGlobalGroupingSets() {
      return globalGroupingSets;
    }

    public void serialize(ByteBuffer byteBuffer) {
      ReadWriteIOUtils.write(groupingKeys.size(), byteBuffer);
      for (Symbol symbol : groupingKeys) {
        Symbol.serialize(symbol, byteBuffer);
      }
      ReadWriteIOUtils.write(groupingSetCount, byteBuffer);
      ReadWriteIOUtils.write(globalGroupingSets.size(), byteBuffer);
      for (int globalGroupingSet : globalGroupingSets) {
        ReadWriteIOUtils.write(globalGroupingSet, byteBuffer);
      }
    }

    public void serialize(DataOutputStream stream) throws IOException {
      ReadWriteIOUtils.write(groupingKeys.size(), stream);
      for (Symbol symbol : groupingKeys) {
        Symbol.serialize(symbol, stream);
      }
      ReadWriteIOUtils.write(groupingSetCount, stream);
      ReadWriteIOUtils.write(globalGroupingSets.size(), stream);
      for (int globalGroupingSet : globalGroupingSets) {
        ReadWriteIOUtils.write(globalGroupingSet, stream);
      }
    }

    public static GroupingSetDescriptor deserialize(ByteBuffer byteBuffer) {
      int size = ReadWriteIOUtils.readInt(byteBuffer);
      List<Symbol> groupingKeys = new ArrayList<>(size);
      while (size-- > 0) {
        groupingKeys.add(Symbol.deserialize(byteBuffer));
      }
      int groupingSetCount = ReadWriteIOUtils.readInt(byteBuffer);
      size = ReadWriteIOUtils.readInt(byteBuffer);
      Set<Integer> globalGroupingSets = new HashSet<>(size);
      while (size-- > 0) {
        globalGroupingSets.add(ReadWriteIOUtils.readInt(byteBuffer));
      }
      return new GroupingSetDescriptor(groupingKeys, groupingSetCount, globalGroupingSets);
    }
  }

  public enum Step {
    PARTIAL(true, true),
    FINAL(false, false),
    INTERMEDIATE(false, true),
    SINGLE(true, false);

    private final boolean inputRaw;
    private final boolean outputPartial;

    Step(boolean inputRaw, boolean outputPartial) {
      this.inputRaw = inputRaw;
      this.outputPartial = outputPartial;
    }

    public boolean isInputRaw() {
      return inputRaw;
    }

    public boolean isOutputPartial() {
      return outputPartial;
    }

    public static Step partialOutput(Step step) {
      if (step.isInputRaw()) {
        return Step.PARTIAL;
      }
      return Step.INTERMEDIATE;
    }

    public static Step partialInput(Step step) {
      if (step.isOutputPartial()) {
        return Step.INTERMEDIATE;
      }
      return Step.FINAL;
    }

    public void serialize(ByteBuffer byteBuffer) {
      ReadWriteIOUtils.write(ordinal(), byteBuffer);
    }

    public void serialize(DataOutputStream stream) throws IOException {
      ReadWriteIOUtils.write(ordinal(), stream);
    }

    public static Step deserialize(ByteBuffer byteBuffer) {
      return Step.values()[ReadWriteIOUtils.readInt(byteBuffer)];
    }
  }

  public static class Aggregation {
    private final ResolvedFunction resolvedFunction;
    private final List<Expression> arguments;
    private final boolean distinct;
    private final Optional<Symbol> filter;
    private final Optional<OrderingScheme> orderingScheme;
    private final Optional<Symbol> mask;
    private final boolean inputOrderedByTimeAscending;

    public Aggregation(
        ResolvedFunction resolvedFunction,
        List<Expression> arguments,
        boolean distinct,
        Optional<Symbol> filter,
        Optional<OrderingScheme> orderingScheme,
        Optional<Symbol> mask) {
      this(resolvedFunction, arguments, distinct, filter, orderingScheme, mask, false);
    }

    public Aggregation(
        ResolvedFunction resolvedFunction,
        List<Expression> arguments,
        boolean distinct,
        Optional<Symbol> filter,
        Optional<OrderingScheme> orderingScheme,
        Optional<Symbol> mask,
        boolean inputOrderedByTimeAscending) {
      this.resolvedFunction =
          requireNonNull(
              resolvedFunction, QueryMessages.EXCEPTION_RESOLVEDFUNCTION_IS_NULL_81B5B93A);
      this.arguments =
          ImmutableList.copyOf(
              requireNonNull(arguments, QueryMessages.EXCEPTION_ARGUMENTS_IS_NULL_B1F6D4F2));
      for (Expression argument : arguments) {
        checkArgument(
            argument instanceof SymbolReference,
            QueryMessages.EXCEPTION_ARGUMENT_MUST_BE_SYMBOL_COLON_ARG_9C176D4D,
            argument.getClass().getSimpleName());
      }
      this.distinct = distinct;
      this.filter = requireNonNull(filter, QueryMessages.EXCEPTION_FILTER_IS_NULL_8F83BD19);
      this.orderingScheme =
          requireNonNull(orderingScheme, QueryMessages.EXCEPTION_ORDERINGSCHEME_IS_NULL_4D4D2F6F);
      this.mask = requireNonNull(mask, QueryMessages.EXCEPTION_MASK_IS_NULL_5A7CEA49);
      this.inputOrderedByTimeAscending = inputOrderedByTimeAscending;
    }

    public ResolvedFunction getResolvedFunction() {
      return resolvedFunction;
    }

    public List<Expression> getArguments() {
      return arguments;
    }

    public boolean isDistinct() {
      return distinct;
    }

    public Optional<Symbol> getFilter() {
      return filter;
    }

    public Optional<OrderingScheme> getOrderingScheme() {
      return orderingScheme;
    }

    public Optional<Symbol> getMask() {
      return mask;
    }

    public boolean isInputOrderedByTimeAscending() {
      return inputOrderedByTimeAscending;
    }

    public boolean hasMask() {
      return mask.isPresent();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      Aggregation that = (Aggregation) o;
      return distinct == that.distinct
          && inputOrderedByTimeAscending == that.inputOrderedByTimeAscending
          && Objects.equals(resolvedFunction, that.resolvedFunction)
          && Objects.equals(arguments, that.arguments)
          && Objects.equals(filter, that.filter)
          && Objects.equals(orderingScheme, that.orderingScheme)
          && Objects.equals(mask, that.mask);
    }

    @Override
    public int hashCode() {
      return Objects.hash(
          resolvedFunction,
          arguments,
          distinct,
          filter,
          orderingScheme,
          mask,
          inputOrderedByTimeAscending);
    }

    public void verifyArguments(Step step) {
      int expectedArgumentCount;
      if (step == Step.SINGLE || step == Step.PARTIAL) {
        expectedArgumentCount = resolvedFunction.getSignature().getArgumentTypes().size();
      } else {
        // Intermediate and final steps get the intermediate value and the lambda functions
        expectedArgumentCount =
            1
                + (int)
                    resolvedFunction.getSignature().getArgumentTypes().stream()
                        .filter(FunctionType.class::isInstance)
                        .count();
      }

      checkArgument(
          expectedArgumentCount == arguments.size(),
          QueryMessages
              .EXCEPTION_ARG_AGGREGATION_FUNCTION_ARG_HAS_ARG_ARGUMENTS_COMMA_BUT_ARG_ARGUMENTS_WERE_PROV_53CC06CF,
          step,
          resolvedFunction.getSignature(),
          expectedArgumentCount,
          arguments.size());
    }

    public void serialize(ByteBuffer byteBuffer) {
      resolvedFunction.serialize(byteBuffer);
      ReadWriteIOUtils.write(arguments.size(), byteBuffer);
      for (Expression argument : arguments) {
        Expression.serialize(argument, byteBuffer);
      }
      ReadWriteIOUtils.write(distinct, byteBuffer);
      ReadWriteIOUtils.write(filter.isPresent(), byteBuffer);
      filter.ifPresent(symbol -> Symbol.serialize(symbol, byteBuffer));
      ReadWriteIOUtils.write(orderingScheme.isPresent(), byteBuffer);
      orderingScheme.ifPresent(scheme -> scheme.serialize(byteBuffer));
      ReadWriteIOUtils.write(mask.isPresent(), byteBuffer);
      mask.ifPresent(symbol -> Symbol.serialize(symbol, byteBuffer));
      ReadWriteIOUtils.write(inputOrderedByTimeAscending, byteBuffer);
    }

    public void serialize(DataOutputStream stream) throws IOException {
      resolvedFunction.serialize(stream);
      ReadWriteIOUtils.write(arguments.size(), stream);
      for (Expression argument : arguments) {
        Expression.serialize(argument, stream);
      }
      ReadWriteIOUtils.write(distinct, stream);
      ReadWriteIOUtils.write(filter.isPresent(), stream);
      if (filter.isPresent()) {
        Symbol.serialize(filter.get(), stream);
      }
      ReadWriteIOUtils.write(orderingScheme.isPresent(), stream);
      if (orderingScheme.isPresent()) {
        orderingScheme.get().serialize(stream);
      }
      ReadWriteIOUtils.write(mask.isPresent(), stream);
      if (mask.isPresent()) {
        Symbol.serialize(mask.get(), stream);
      }
      ReadWriteIOUtils.write(inputOrderedByTimeAscending, stream);
    }

    public static Aggregation deserialize(ByteBuffer byteBuffer) {
      ResolvedFunction function = ResolvedFunction.deserialize(byteBuffer);
      int size = ReadWriteIOUtils.readInt(byteBuffer);
      List<Expression> arguments = new ArrayList<>(size);
      while (size-- > 0) {
        arguments.add(Expression.deserialize(byteBuffer));
      }
      boolean distinct = ReadWriteIOUtils.readBool(byteBuffer);
      Optional<Symbol> filter = Optional.empty();
      if (ReadWriteIOUtils.readBool(byteBuffer)) {
        filter = Optional.of(Symbol.deserialize(byteBuffer));
      }
      Optional<OrderingScheme> orderingScheme = Optional.empty();
      if (ReadWriteIOUtils.readBool(byteBuffer)) {
        orderingScheme = Optional.of(OrderingScheme.deserialize(byteBuffer));
      }
      Optional<Symbol> mask = Optional.empty();
      if (ReadWriteIOUtils.readBool(byteBuffer)) {
        mask = Optional.of(Symbol.deserialize(byteBuffer));
      }
      boolean inputOrderedByTimeAscending = ReadWriteIOUtils.readBool(byteBuffer);
      return new Aggregation(
          function, arguments, distinct, filter, orderingScheme, mask, inputOrderedByTimeAscending);
    }
  }

  public static Builder builderFrom(AggregationNode node) {
    return new Builder(node);
  }

  public static class Builder {
    private PlanNodeId id;
    private PlanNode source;
    private Map<Symbol, Aggregation> aggregations;
    private GroupingSetDescriptor groupingSets;
    private List<Symbol> preGroupedSymbols;
    private Step step;
    private Optional<Symbol> hashSymbol;
    private Optional<Symbol> groupIdSymbol;
    private Map<Symbol, Symbol> groupingKeysMapping;

    public Builder(AggregationNode node) {
      requireNonNull(node, QueryMessages.EXCEPTION_NODE_IS_NULL_C1479F4A);
      this.id = node.getPlanNodeId();
      this.source = node.getChild();
      this.aggregations = node.getAggregations();
      this.groupingSets = node.getGroupingSets();
      this.preGroupedSymbols = node.getPreGroupedSymbols();
      this.step = node.getStep();
      this.hashSymbol = node.getHashSymbol();
      this.groupIdSymbol = node.getGroupIdSymbol();
      this.groupingKeysMapping = node.getGroupingKeysMapping();
    }

    public Builder setId(PlanNodeId id) {
      this.id = requireNonNull(id, QueryMessages.EXCEPTION_ID_IS_NULL_9D5D27B1);
      return this;
    }

    public Builder setSource(PlanNode source) {
      this.source = requireNonNull(source, QueryMessages.EXCEPTION_SOURCE_IS_NULL_45946547);
      return this;
    }

    public Builder setAggregations(Map<Symbol, Aggregation> aggregations) {
      this.aggregations =
          requireNonNull(aggregations, QueryMessages.EXCEPTION_AGGREGATIONS_IS_NULL_CFE9CD2E);
      return this;
    }

    public Builder setGroupingSets(GroupingSetDescriptor groupingSets) {
      this.groupingSets =
          requireNonNull(groupingSets, QueryMessages.EXCEPTION_GROUPINGSETS_IS_NULL_8EE6D9BF);
      // Keep only the materialized grouping keys that are still grouping keys; new grouping keys
      // use the identity mapping. This keeps the sparse mapping valid when a rule rebuilds the
      // grouping sets (e.g. correlated aggregation decorrelation).
      if (!groupingKeysMapping.isEmpty()) {
        Map<Symbol, Symbol> retainedMapping = new HashMap<>();
        for (Symbol groupingKey : groupingSets.getGroupingKeys()) {
          Symbol outputKey = groupingKeysMapping.get(groupingKey);
          if (outputKey != null) {
            retainedMapping.put(groupingKey, outputKey);
          }
        }
        groupingKeysMapping = retainedMapping;
      }
      return this;
    }

    public Builder setPreGroupedSymbols(List<Symbol> preGroupedSymbols) {
      this.preGroupedSymbols =
          requireNonNull(
              preGroupedSymbols, QueryMessages.EXCEPTION_PREGROUPEDSYMBOLS_IS_NULL_DC24FF7B);
      return this;
    }

    public Builder setStep(Step step) {
      this.step = requireNonNull(step, QueryMessages.EXCEPTION_STEP_IS_NULL_F83262DA);
      return this;
    }

    public Builder setHashSymbol(Optional<Symbol> hashSymbol) {
      this.hashSymbol =
          requireNonNull(hashSymbol, QueryMessages.EXCEPTION_HASHSYMBOL_IS_NULL_1BD487F2);
      return this;
    }

    public Builder setGroupIdSymbol(Optional<Symbol> groupIdSymbol) {
      this.groupIdSymbol =
          requireNonNull(groupIdSymbol, QueryMessages.EXCEPTION_GROUPIDSYMBOL_IS_NULL_BFD3763D);
      return this;
    }

    public Builder setGroupingKeysMapping(Map<Symbol, Symbol> groupingKeysMapping) {
      this.groupingKeysMapping =
          requireNonNull(
              groupingKeysMapping, QueryMessages.EXCEPTION_GROUPINGKEYSMAPPING_IS_NULL_F65FFE60);
      return this;
    }

    public AggregationNode build() {
      return new AggregationNode(
          id,
          source,
          aggregations,
          groupingSets,
          preGroupedSymbols,
          step,
          hashSymbol,
          groupIdSymbol,
          groupingKeysMapping);
    }
  }
}
