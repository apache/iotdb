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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNotNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LikePredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Row;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.schema.filter.SchemaFilter;
import org.apache.iotdb.commons.schema.filter.SchemaFilterType;
import org.apache.iotdb.commons.schema.filter.impl.StringValueFilterVisitor;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.AbstractSingleChildFilter;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.NotFilter;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.TagFilter;
import org.apache.iotdb.commons.schema.filter.impl.values.PreciseFilter;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.schema.CheckSchemaPredicateVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.schema.ConvertSchemaPredicateToFilterVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Pair;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

public class SchemaPredicateUtil {

  private SchemaPredicateUtil() {}

  // Resolve the permutation once per IN list. Separating the columns into scalar INs would
  // introduce devices that do not occur in any of the supplied tuples.
  static Set<IDeviceID> getTupleDeviceIds(InPredicate predicate, TsTable table) {
    int size = table.getTagNum();
    if (size == 0
        || !(predicate.getValue() instanceof Row columns)
        || columns.getItems().size() != size
        || !(predicate.getValueList() instanceof InListExpression list)) {
      return Collections.emptySet();
    }
    int[] ordinals = new int[size];
    boolean[] seen = new boolean[size];
    for (int i = 0; i < size; i++) {
      if (!(columns.getItems().get(i) instanceof SymbolReference symbol)) {
        return Collections.emptySet();
      }
      int ordinal = table.getTagColumnOrdinal(symbol.getName());
      if (ordinal < 0 || ordinal >= size || seen[ordinal]) {
        return Collections.emptySet();
      }
      seen[ordinal] = true;
      ordinals[i] = ordinal;
    }

    Set<IDeviceID> devices = new LinkedHashSet<>();
    String[] values = new String[size];
    for (Expression item : list.getValues()) {
      if (!(item instanceof Row row) || row.getItems().size() != size) {
        return Collections.emptySet();
      }
      for (int i = 0; i < size; i++) {
        if (!(row.getItems().get(i) instanceof StringLiteral literal)) {
          return Collections.emptySet();
        }
        values[ordinals[i]] = literal.getValue();
      }
      devices.add(
          TableDeviceSchemaFetcher.convertTagValuesToDeviceID(table.getTableName(), values));
    }
    return devices;
  }

  // Reuse the common bindings for all disjunctions in a conjunction. The residual filter
  // still checks every outer predicate, including constraints that cannot supply a TAG.
  static final class ExactTagTuple {
    private final String tableName;
    private final Map<String, Integer> tagOrdinals = new HashMap<>();
    private final Function<String, Integer> lookupOrdinal;
    private final String[] commonValues;
    private final boolean[] commonBound;
    private final String[] values;
    private final boolean[] bound;

    ExactTagTuple(TsTable table, List<Expression> predicates) {
      tableName = table.getTableName();
      lookupOrdinal = table::getTagColumnOrdinal;
      values = new String[table.getTagNum()];
      // A bound SQL NULL is distinct from a TAG missing from this arm.
      bound = new boolean[values.length];
      for (Expression predicate : predicates) {
        bind(predicate);
      }
      commonValues = values.clone();
      commonBound = bound.clone();
    }

    Set<IDeviceID> getDeviceIds(LogicalExpression disjunction) {
      // Validate first so even a late fuzzy arm can fall back without allocating device IDs.
      if (values.length == 0
          || disjunction.getOperator() != LogicalExpression.Operator.OR
          || !collect(disjunction, null)) {
        return Collections.emptySet();
      }
      Set<IDeviceID> devices = new LinkedHashSet<>();
      collect(disjunction, devices);
      return devices;
    }

    private boolean collect(Expression arm, Set<IDeviceID> devices) {
      if (arm instanceof LogicalExpression logical
          && logical.getOperator() == LogicalExpression.Operator.OR) {
        for (int i = 0; i < logical.getTerms().size(); i++) {
          if (!collect(logical.getTerms().get(i), devices)) {
            return false;
          }
        }
        return true;
      }
      System.arraycopy(commonValues, 0, values, 0, values.length);
      System.arraycopy(commonBound, 0, bound, 0, bound.length);
      if (!bind(arm)) {
        return false;
      }
      if (devices != null) {
        devices.add(TableDeviceSchemaFetcher.convertTagValuesToDeviceID(tableName, values));
        return true;
      }
      for (boolean present : bound) {
        if (!present) {
          return false;
        }
      }
      return true;
    }

    private boolean bind(Expression expression) {
      if (expression instanceof LogicalExpression logical
          && logical.getOperator() == LogicalExpression.Operator.AND) {
        for (int i = 0; i < logical.getTerms().size(); i++) {
          if (!bind(logical.getTerms().get(i))) {
            return false;
          }
        }
        return true;
      }
      if (expression instanceof IsNullPredicate isNull) {
        return bindTag(isNull.getValue(), null);
      }
      if (!(expression instanceof ComparisonExpression equality)
          || equality.getOperator() != ComparisonExpression.Operator.EQUAL) {
        return false;
      }
      if (equality.getRight() instanceof StringLiteral literal) {
        return bindTag(equality.getLeft(), literal.getValue());
      }
      return equality.getLeft() instanceof StringLiteral literal
          && bindTag(equality.getRight(), literal.getValue());
    }

    private boolean bindTag(Expression column, String value) {
      if (!(column instanceof SymbolReference symbol)) {
        return false;
      }
      int index = tagOrdinals.computeIfAbsent(symbol.getName(), lookupOrdinal);
      if (index < 0
          || index >= bound.length
          || (bound[index] && !Objects.equals(values[index], value))) {
        return false;
      }
      bound[index] = true;
      values[index] = value;
      return true;
    }
  }

  // The schema filter visitor assumes simple string predicates. Keep computed expressions and
  // predicates that need SQL three-valued logic on the normal ShowDevice path.
  static boolean canFilterDevice(Expression predicate, TsTable table, List<String> attributes) {
    if (predicate instanceof LogicalExpression logical) {
      return logical.getTerms().stream().allMatch(term -> canFilterDevice(term, table, attributes));
    }
    Expression column;
    if (predicate instanceof ComparisonExpression comparison
        && comparison.getOperator() != ComparisonExpression.Operator.IS_DISTINCT_FROM
        && (comparison.getLeft() instanceof StringLiteral
            || comparison.getRight() instanceof StringLiteral)) {
      column =
          comparison.getLeft() instanceof StringLiteral
              ? comparison.getRight()
              : comparison.getLeft();
    } else if (predicate instanceof IsNullPredicate isNull) {
      column = isNull.getValue();
    } else if (predicate instanceof IsNotNullPredicate isNotNull) {
      column = isNotNull.getValue();
    } else if (predicate instanceof InPredicate in
        && in.getValueList() instanceof InListExpression list
        && list.getValues().stream().allMatch(StringLiteral.class::isInstance)) {
      column = in.getValue();
    } else if (predicate instanceof LikePredicate like
        && like.getPattern() instanceof StringLiteral
        && like.getEscape().map(StringLiteral.class::isInstance).orElse(true)) {
      column = like.getValue();
    } else if (predicate instanceof BetweenPredicate between
        && between.getMin() instanceof StringLiteral
        && between.getMax() instanceof StringLiteral) {
      column = between.getValue();
    } else {
      return false;
    }
    return column instanceof SymbolReference symbol
        && (table.getTagColumnOrdinal(symbol.getName()) >= 0
            || attributes.contains(symbol.getName()));
  }

  // pair.left is expressions that only contain tag columns
  // pair.right is expressions that contain at least one attribute column
  static Pair<List<Expression>, List<Expression>> separateTagDeterminedPredicate(
      final List<Expression> expressionList,
      final TsTable table,
      final MPPQueryContext queryContext,
      final boolean isDirectDeviceQuery) {
    final List<Expression> tagDeterminedList = new ArrayList<>();
    final List<Expression> tagFuzzyList = new ArrayList<>();
    final CheckSchemaPredicateVisitor visitor = new CheckSchemaPredicateVisitor();
    final CheckSchemaPredicateVisitor.Context context =
        new CheckSchemaPredicateVisitor.Context(table, queryContext, isDirectDeviceQuery);
    for (final Expression expression : expressionList) {
      if (Objects.isNull(expression)) {
        continue;
      }
      if (expression instanceof InPredicate in && in.getValue() instanceof Row) {
        // Evaluate unsupported combinations and nullable tuples as rows in SchemaRegion.
        tagFuzzyList.add(in);
        continue;
      }
      if (expression instanceof BetweenPredicate) {
        final BetweenPredicate predicate = (BetweenPredicate) expression;

        // Separate the between predicate to simplify the logic and to handle cases like '2' between
        // tag1 and attr2 / tag1 between '2' and attr1
        separateExpression(
            new ComparisonExpression(
                ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
                predicate.getMin(),
                predicate.getValue()),
            tagDeterminedList,
            tagFuzzyList,
            visitor,
            context);
        separateExpression(
            new ComparisonExpression(
                ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
                predicate.getValue(),
                predicate.getMax()),
            tagDeterminedList,
            tagFuzzyList,
            visitor,
            context);
        continue;
      }
      separateExpression(expression, tagDeterminedList, tagFuzzyList, visitor, context);
    }
    return new Pair<>(tagDeterminedList, tagFuzzyList);
  }

  private static void separateExpression(
      final Expression expression,
      final List<Expression> tagDeterminedList,
      final List<Expression> tagFuzzyList,
      final CheckSchemaPredicateVisitor visitor,
      final CheckSchemaPredicateVisitor.Context context) {
    if (Boolean.TRUE.equals(expression.accept(visitor, context))) {
      tagFuzzyList.add(expression);
    } else {
      tagDeterminedList.add(expression);
    }
  }

  // input and-concat filter list
  // return or concat filter list, inner which all filter is and concat
  // e.g. (a OR b) AND (c OR d) -> (a AND c) OR (a AND d) OR (b AND c) OR (b AND d)
  // if input is empty, then return [[]]
  static List<Map<Integer, List<SchemaFilter>>> convertTagPredicateToOrConcatList(
      final List<Expression> schemaFilterList,
      final TsTable table,
      final AtomicBoolean mayContainDuplicateDevice) {
    final ConvertSchemaPredicateToFilterVisitor visitor =
        new ConvertSchemaPredicateToFilterVisitor();
    final ConvertSchemaPredicateToFilterVisitor.Context context =
        new ConvertSchemaPredicateToFilterVisitor.Context(table);

    final List<List<Expression>> orConcatList =
        schemaFilterList.stream()
            .map(
                expression ->
                    IrUtils.extractOrPredicatesWithInExpanded(
                        expression, mayContainDuplicateDevice))
            .collect(Collectors.toList());
    final int orSize = orConcatList.size();
    int remainingCaseNum = orConcatList.stream().map(List::size).reduce(1, (a, b) -> a * b);
    final List<Map<Integer, List<SchemaFilter>>> result = new ArrayList<>();
    final int[] indexes = new int[orSize]; // index count, each case represents one possible result
    boolean hasConflictFilter;
    Expression currentExpression;
    while (remainingCaseNum > 0) {
      hasConflictFilter = false;
      final Map<Integer, List<SchemaFilter>> oneCase = new HashMap<>();
      for (int j = 0; j < orSize; j++) {
        currentExpression = orConcatList.get(j).get(indexes[j]);
        if (!handleFilter(
            (AbstractSingleChildFilter) currentExpression.accept(visitor, context), oneCase)) {
          hasConflictFilter = true;
          break;
        }
      }

      if (!hasConflictFilter) {
        result.add(oneCase);
      }

      for (int k = orSize - 1; k >= 0; k--) {
        indexes[k]++;
        if (indexes[k] < orConcatList.get(k).size()) {
          break;
        }
        indexes[k] = 0;
      }
      remainingCaseNum--;
    }
    return result;
  }

  private static boolean handleFilter(
      final AbstractSingleChildFilter filter,
      final Map<Integer, List<SchemaFilter>> index2FilterMap) {
    // We assume that only "not" and "TagFilter" is possible here to be the root filter
    // There won't be any attribute filters here currently

    // First refactor the not filters
    AbstractSingleChildFilter currentFilter = filter;
    boolean isNotFilter = false;
    while (currentFilter.getSchemaFilterType().equals(SchemaFilterType.NOT)) {
      currentFilter = (AbstractSingleChildFilter) currentFilter.getChild();
      isNotFilter = !isNotFilter;
    }

    final int index = ((TagFilter) currentFilter).getIndex();
    final SchemaFilter childFilter = currentFilter.getChild();

    // Compress the not filters and put them after the tag filter,
    // to simplify the logics in schema regions
    if (isNotFilter) {
      currentFilter.setChild(new NotFilter(childFilter));
    }

    if (!index2FilterMap.containsKey(index)) {
      index2FilterMap.computeIfAbsent(index, k -> new ArrayList<>()).add(currentFilter);
    } else if (!isNotFilter && childFilter.getSchemaFilterType().equals(SchemaFilterType.PRECISE)) {
      if (index2FilterMap.get(index).stream()
          .allMatch(
              existingFilter ->
                  Boolean.TRUE.equals(
                      existingFilter.accept(
                          StringValueFilterVisitor.getInstance(),
                          ((PreciseFilter) childFilter).getValue())))) {
        index2FilterMap.put(index, Collections.singletonList(currentFilter));
      } else {
        return false;
      }
    } else {
      final SchemaFilter firstFilter = index2FilterMap.get(index).get(0);
      if ((firstFilter.getSchemaFilterType().equals(SchemaFilterType.TAG))
          && ((TagFilter) firstFilter)
              .getChild()
              .getSchemaFilterType()
              .equals(SchemaFilterType.PRECISE)) {
        return Boolean.TRUE.equals(
            currentFilter.accept(
                StringValueFilterVisitor.getInstance(),
                ((PreciseFilter) ((TagFilter) firstFilter).getChild()).getValue()));
      } else {
        index2FilterMap.get(index).add(currentFilter);
      }
    }
    return true;
  }

  static List<Integer> extractTagSingleMatchExpressionCases(
      final List<Map<Integer, List<SchemaFilter>>> index2FilterMapList,
      final TsTable tableInstance) {
    final List<Integer> selectedExpressionCases = new ArrayList<>();
    final int tagCount = tableInstance.getTagNum();
    for (int i = 0; i < index2FilterMapList.size(); i++) {
      final Map<Integer, List<SchemaFilter>> filterMap = index2FilterMapList.get(i);
      if (tagCount > 0
          && filterMap.size() == tagCount
          && filterMap.values().stream()
              .allMatch(
                  filterList ->
                      filterList.get(0).getSchemaFilterType().equals(SchemaFilterType.TAG)
                          && ((TagFilter) filterList.get(0))
                              .getChild()
                              .getSchemaFilterType()
                              .equals(SchemaFilterType.PRECISE))) {
        selectedExpressionCases.add(i);
      }
    }
    return selectedExpressionCases;
  }

  // compact and-concat expression list to one expression
  static Expression compactTagFuzzyPredicate(final List<Expression> expressionList) {
    if (expressionList.isEmpty()) {
      return null;
    }
    return expressionList.size() > 1
        ? new LogicalExpression(LogicalExpression.Operator.AND, expressionList)
        : expressionList.get(0);
  }
}
