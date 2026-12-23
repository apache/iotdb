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

package org.apache.iotdb.db.queryengine.transformation.dag.transformer.unary;

import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.db.queryengine.transformation.api.LayerReader;
import org.apache.iotdb.db.queryengine.transformation.api.YieldableState;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BooleanColumnBuilder;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.utils.Binary;
import org.junit.Assert;
import org.junit.Test;

import java.util.Optional;
import java.util.regex.Pattern;

public class RegularTransformerTest {

  private static final String NESTED_QUANTIFIER_REGEX = "(a+)+s";
  private static final String LONG_MISMATCH_INPUT = "a".repeat(3000) + "b";

  @Test
  public void testRegularTransformerBoundsRegex() throws Exception {
    final RegularTransformer transformer =
        new RegularTransformer(new StubTextLayerReader(), Pattern.compile(NESTED_QUANTIFIER_REGEX));

    final Column[] benignColumns = createColumns("aaas");
    final BooleanColumnBuilder benignBuilder = new BooleanColumnBuilder(null, 1);
    transformer.transform(benignColumns, benignBuilder);
    Assert.assertTrue(benignBuilder.build().getBoolean(0));

    final Column[] badColumns = createColumns(LONG_MISMATCH_INPUT);
    final BooleanColumnBuilder badBuilder = new BooleanColumnBuilder(null, 1);
    final IllegalStateException ex =
        Assert.assertThrows(
            IllegalStateException.class, () -> transformer.transform(badColumns, badBuilder));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, ex.getMessage());
  }

  private static Column[] createColumns(final String value) {
    final Column valueColumn =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary(value, TSFileConfig.STRING_CHARSET)});
    final Column timeColumn = new TimeColumn(1, new long[] {1L});
    return new Column[] {valueColumn, timeColumn};
  }

  private static final class StubTextLayerReader implements LayerReader {

    @Override
    public boolean isConstantPointReader() {
      return false;
    }

    @Override
    public void consumedAll() {}

    @Override
    public Column[] current() {
      return new Column[0];
    }

    @Override
    public TSDataType[] getDataTypes() {
      return new TSDataType[] {TSDataType.TEXT};
    }

    @Override
    public YieldableState yield() {
      return YieldableState.NOT_YIELDABLE_NO_MORE_DATA;
    }
  }
}
