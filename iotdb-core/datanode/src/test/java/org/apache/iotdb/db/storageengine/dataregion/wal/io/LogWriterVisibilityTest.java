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

package org.apache.iotdb.db.storageengine.dataregion.wal.io;

import org.junit.Test;

import java.lang.reflect.Modifier;

import static org.junit.Assert.assertTrue;

public class LogWriterVisibilityTest {

  /** Verify that originalSize stays volatile so the iterator can see size updates on timeout. */
  @Test
  public void testOriginalSizeIsVisibleAcrossThreads() throws NoSuchFieldException {
    // A concurrent read can pass by chance even without volatile, so check the modifier directly.
    assertTrue(
        "originalSize is updated by the WAL sync thread and read by other WAL threads",
        Modifier.isVolatile(LogWriter.class.getDeclaredField("originalSize").getModifiers()));
  }
}
