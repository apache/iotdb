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

package org.apache.iotdb.calc.transformation.dag.column.unary;

import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.unary.scalar.RegexpLike2ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.unary.scalar.RegexpLikeColumnTransformer;
import org.apache.iotdb.commons.i18n.UtilMessages;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.BinaryType;
import org.apache.tsfile.read.common.type.BooleanType;
import org.apache.tsfile.utils.Binary;
import org.junit.Assert;
import org.junit.Test;

import java.util.Optional;
import java.util.regex.Pattern;

public class BoundedRegexColumnTransformerTest {

  private static final String NESTED_QUANTIFIER_REGEX = "(a+)+s";
  private static final String LONG_MISMATCH_INPUT = "a".repeat(3000) + "b";

  @Test
  public void testRegularColumnTransformerBoundsRegex() {
    final IdentityColumnTransformer input = new IdentityColumnTransformer(BinaryType.TEXT, 0);
    final RegularColumnTransformer transformer =
        new RegularColumnTransformer(
            BooleanType.BOOLEAN, input, Pattern.compile(NESTED_QUANTIFIER_REGEX));
    input.addReferenceCount();
    transformer.addReferenceCount();

    input.initFromTsBlock(createSingleColumnBlock("aaas"));
    transformer.evaluate();
    Assert.assertTrue(transformer.getColumn().getBoolean(0));
    transformer.clearCache();

    input.initFromTsBlock(createSingleColumnBlock(LONG_MISMATCH_INPUT));
    final IllegalStateException ex =
        Assert.assertThrows(IllegalStateException.class, transformer::evaluate);
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, ex.getMessage());
    transformer.clearCache();

    input.initFromTsBlock(createSingleColumnBlock(LONG_MISMATCH_INPUT));
    final IllegalStateException selectionEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> transformer.evaluateWithSelection(new boolean[] {true}));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        selectionEx.getMessage());
  }

  @Test
  public void testRegexpLikeColumnTransformerBoundsRegex() {
    final IdentityColumnTransformer input = new IdentityColumnTransformer(BinaryType.TEXT, 0);
    final RegexpLikeColumnTransformer transformer =
        new RegexpLikeColumnTransformer(BooleanType.BOOLEAN, input, NESTED_QUANTIFIER_REGEX);
    input.addReferenceCount();
    transformer.addReferenceCount();

    input.initFromTsBlock(createSingleColumnBlock("aaas"));
    transformer.evaluate();
    Assert.assertTrue(transformer.getColumn().getBoolean(0));
    transformer.clearCache();

    input.initFromTsBlock(createSingleColumnBlock(LONG_MISMATCH_INPUT));
    final IllegalStateException ex =
        Assert.assertThrows(IllegalStateException.class, transformer::evaluate);
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, ex.getMessage());
    transformer.clearCache();

    input.initFromTsBlock(createSingleColumnBlock(LONG_MISMATCH_INPUT));
    final IllegalStateException selectionEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> transformer.evaluateWithSelection(new boolean[] {true}));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        selectionEx.getMessage());
  }

  @Test
  public void testRegexpLike2ColumnTransformerBoundsRegex() {
    final IdentityColumnTransformer left = new IdentityColumnTransformer(BinaryType.TEXT, 0);
    final IdentityColumnTransformer right = new IdentityColumnTransformer(BinaryType.TEXT, 1);
    final RegexpLike2ColumnTransformer transformer =
        new RegexpLike2ColumnTransformer(BooleanType.BOOLEAN, left, right);
    left.addReferenceCount();
    right.addReferenceCount();
    transformer.addReferenceCount();

    final TsBlock benignBlock = createTwoColumnBlock("aaas", NESTED_QUANTIFIER_REGEX);
    left.initFromTsBlock(benignBlock);
    right.initFromTsBlock(benignBlock);
    transformer.evaluate();
    Assert.assertTrue(transformer.getColumn().getBoolean(0));
    transformer.clearCache();

    final TsBlock badBlock = createTwoColumnBlock(LONG_MISMATCH_INPUT, NESTED_QUANTIFIER_REGEX);
    left.initFromTsBlock(badBlock);
    right.initFromTsBlock(badBlock);
    final IllegalStateException ex =
        Assert.assertThrows(IllegalStateException.class, transformer::evaluate);
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, ex.getMessage());
    transformer.clearCache();

    left.initFromTsBlock(badBlock);
    right.initFromTsBlock(badBlock);
    final IllegalStateException selectionEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> transformer.evaluateWithSelection(new boolean[] {true}));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        selectionEx.getMessage());
  }

  private static TsBlock createSingleColumnBlock(final String value) {
    final TimeColumn timeColumn = new TimeColumn(1, new long[] {1L});
    final Column valueColumn =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary(value, TSFileConfig.STRING_CHARSET)});
    return new TsBlock(timeColumn, valueColumn);
  }

  private static TsBlock createTwoColumnBlock(final String leftValue, final String rightValue) {
    final TimeColumn timeColumn = new TimeColumn(1, new long[] {1L});
    final Column leftColumn =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary(leftValue, TSFileConfig.STRING_CHARSET)});
    final Column rightColumn =
        new BinaryColumn(
            1,
            Optional.empty(),
            new Binary[] {new Binary(rightValue, TSFileConfig.STRING_CHARSET)});
    return new TsBlock(timeColumn, leftColumn, rightColumn);
  }
}
