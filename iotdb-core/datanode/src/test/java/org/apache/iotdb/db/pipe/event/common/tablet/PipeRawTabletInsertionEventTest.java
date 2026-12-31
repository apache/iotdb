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

package org.apache.iotdb.db.pipe.event.common.tablet;

import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;

import org.apache.tsfile.write.record.Tablet;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(PipeMemoryWeightUtil.class)
public class PipeRawTabletInsertionEventTest {

  @Test
  public void testTabletMemoryUsageIsReusedForMemoryReservation() {
    final Tablet tablet = Mockito.mock(Tablet.class);
    final PipeRawTabletInsertionEvent event = new PipeRawTabletInsertionEvent(false, tablet, false);
    PowerMockito.mockStatic(PipeMemoryWeightUtil.class);
    when(PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet)).thenReturn(1024L);

    try {
      final long tabletMemoryUsageInBytes = event.getTabletMemoryUsageInBytes();
      Assert.assertTrue(event.increaseReferenceCount(getClass().getName()));

      Assert.assertEquals(
          tabletMemoryUsageInBytes, event.getEventMemoryBlock().getMemoryUsageInBytes());
      Assert.assertEquals(tabletMemoryUsageInBytes, event.getTabletMemoryUsageInBytes());
      PowerMockito.verifyStatic(PipeMemoryWeightUtil.class, times(1));
      PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet);
    } finally {
      event.close();
    }
  }
}
