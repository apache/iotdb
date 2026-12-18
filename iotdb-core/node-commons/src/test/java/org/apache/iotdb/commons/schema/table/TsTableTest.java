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

public class TsTableTest {

  // A cached negative result is invalidated when an ATTRIBUTE column is added or removed.
  @Test
  public void testHasAttributeColumnsAfterAddAndRemove() {
    final TsTable table = new TsTable("test");
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    table.addColumnSchema(new TagColumnSchema("tag", TSDataType.STRING));
    table.addColumnSchema(new FieldColumnSchema("field", TSDataType.INT32));

    Assert.assertFalse(table.hasAttributeColumns());
    Assert.assertFalse(table.hasAttributeColumns());

    table.addColumnSchema(new AttributeColumnSchema("attribute", TSDataType.STRING));
    Assert.assertTrue(table.hasAttributeColumns());

    table.removeColumnSchema("attribute");
    Assert.assertFalse(table.hasAttributeColumns());
  }

  // Replacing a column with the same name and renaming an ATTRIBUTE column both preserve the
  // cached answer only when the resulting schema still contains an ATTRIBUTE column.
  @Test
  public void testHasAttributeColumnsAfterReplacementAndRename() {
    final TsTable table = new TsTable("test");
    table.addColumnSchema(new AttributeColumnSchema("column", TSDataType.STRING));
    Assert.assertTrue(table.hasAttributeColumns());

    table.addColumnSchema(new FieldColumnSchema("column", TSDataType.INT32));
    Assert.assertFalse(table.hasAttributeColumns());

    table.addColumnSchema(new AttributeColumnSchema("another", TSDataType.STRING));
    Assert.assertTrue(table.hasAttributeColumns());
    table.renameColumnSchema("another", "renamed");
    Assert.assertTrue(table.hasAttributeColumns());
    table.removeColumnSchema("renamed");
    Assert.assertFalse(table.hasAttributeColumns());
  }

  // Tables created from a column list and copied from another table compute the cache from their
  // own schema contents.
  @Test
  public void testHasAttributeColumnsForConstructedAndCopiedTables() {
    final TsTable table =
        new TsTable(
            "test",
            ImmutableList.of(
                new TimeColumnSchema("time", TSDataType.INT64),
                new AttributeColumnSchema("attribute", TSDataType.STRING)));
    Assert.assertTrue(table.hasAttributeColumns());

    final TsTable copiedTable = new TsTable(table);
    Assert.assertTrue(copiedTable.hasAttributeColumns());
    copiedTable.removeColumnSchema("attribute");
    Assert.assertFalse(copiedTable.hasAttributeColumns());
    Assert.assertTrue(table.hasAttributeColumns());
  }
}
