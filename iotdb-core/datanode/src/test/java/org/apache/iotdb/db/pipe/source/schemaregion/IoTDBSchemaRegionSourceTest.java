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

package org.apache.iotdb.db.pipe.source.schemaregion;

import org.apache.iotdb.commons.pipe.event.PipeSnapshotEvent;
import org.apache.iotdb.commons.pipe.event.PipeWritePlanEvent;
import org.apache.iotdb.db.tools.schema.SRStatementGenerator;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;

public class IoTDBSchemaRegionSourceTest {

  @Test
  public void testMissingSourceUserPreservesEventsAndSnapshots() {
    final IoTDBSchemaRegionSource source = new IoTDBSchemaRegionSource();
    final PipeWritePlanEvent event = Mockito.mock(PipeWritePlanEvent.class);

    Assert.assertSame(event, source.trimRealtimeEventByPrivilege(event).get(0));
    Assert.assertTrue(source.canSkipSnapshotPrivilegeCheck(Mockito.mock(PipeSnapshotEvent.class)));
  }

  @Test
  public void testCloseClosesPartiallyConsumedSnapshotGenerator() throws Exception {
    final IoTDBSchemaRegionSource source = new IoTDBSchemaRegionSource();
    final SRStatementGenerator generator = Mockito.mock(SRStatementGenerator.class);
    final Field generatorField = IoTDBSchemaRegionSource.class.getDeclaredField("generator");
    generatorField.setAccessible(true);
    generatorField.set(source, generator);

    source.close();

    Mockito.verify(generator).close();
  }
}
