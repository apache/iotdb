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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.commons.schema.table;

import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.enums.TSDataType;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public class TsTableTest {

  // A cached negative result is invalidated when an ATTRIBUTE column is added or removed.
  @Test
  public void testAttributeColumnInfoAfterAddAndRemove() {
    final TsTable table = new TsTable("test");
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    table.addColumnSchema(new TagColumnSchema("tag", TSDataType.STRING));
    table.addColumnSchema(new FieldColumnSchema("field", TSDataType.INT32));

    Assert.assertFalse(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);
    Assert.assertFalse(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);

    table.addColumnSchema(new AttributeColumnSchema("attribute", TSDataType.STRING));
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);

    table.removeColumnSchema("attribute");
    Assert.assertFalse(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);
  }

  // Replacing a column with the same name and renaming an ATTRIBUTE column both preserve the
  // cached answer only when the resulting schema still contains an ATTRIBUTE column.
  @Test
  public void testAttributeColumnInfoAfterReplacementAndRename() {
    final TsTable table = new TsTable("test");
    table.addColumnSchema(new AttributeColumnSchema("column", TSDataType.STRING));
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);

    table.addColumnSchema(new FieldColumnSchema("column", TSDataType.INT32));
    Assert.assertFalse(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);

    table.addColumnSchema(new AttributeColumnSchema("another", TSDataType.STRING));
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);
    table.renameColumnSchema("another", "renamed");
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);
    table.removeColumnSchema("renamed");
    Assert.assertFalse(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);
  }

  // Tables created from a column list and copied from another table compute the cache from their
  // own schema contents.
  @Test
  public void testAttributeColumnInfoForConstructedAndCopiedTables() {
    final TsTable table =
        new TsTable(
            "test",
            ImmutableList.of(
                new TimeColumnSchema("time", TSDataType.INT64),
                new AttributeColumnSchema("attribute", TSDataType.STRING)));
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);

    final TsTable copiedTable = new TsTable(table);
    Assert.assertTrue(copiedTable.getAttributeAndVariantColumnInfo().hasAttributeColumn);
    copiedTable.removeColumnSchema("attribute");
    Assert.assertFalse(copiedTable.getAttributeAndVariantColumnInfo().hasAttributeColumn);
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().hasAttributeColumn);
  }

  // A cached VARIANT answer is invalidated when a VARIANT column is added or removed, and each
  // VARIANT column carries its index among the VARIANT columns in table column order.
  @Test
  public void testVariantColumnInfoAfterAddAndRemove() {
    final TsTable table = new TsTable("test");
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    table.addColumnSchema(new FieldColumnSchema("field", TSDataType.INT32));
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().variantColumnIndexMap.isEmpty());

    table.addColumnSchema(new FieldColumnSchema("variantField1", TSDataType.VARIANT));
    table.addColumnSchema(new FieldColumnSchema("otherField", TSDataType.DOUBLE));
    table.addColumnSchema(new FieldColumnSchema("variantField2", TSDataType.VARIANT));
    final Map<String, Integer> expected = new LinkedHashMap<>();
    expected.put("variantField1", 0);
    expected.put("variantField2", 1);
    Assert.assertEquals(expected, table.getAttributeAndVariantColumnInfo().variantColumnIndexMap);

    table.removeColumnSchema("variantField1");
    Assert.assertEquals(
        Collections.singletonMap("variantField2", 0),
        table.getAttributeAndVariantColumnInfo().variantColumnIndexMap);

    table.removeColumnSchema("variantField2");
    Assert.assertTrue(table.getAttributeAndVariantColumnInfo().variantColumnIndexMap.isEmpty());
  }
}
