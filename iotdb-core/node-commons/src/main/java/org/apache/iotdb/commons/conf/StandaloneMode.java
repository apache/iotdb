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

package org.apache.iotdb.commons.conf;

import org.apache.iotdb.commons.utils.TestOnly;

/**
 * Runtime indicator for single-node standalone deployments where all regions and query fragment
 * instances execute inside one DataNode without cross-node RPC coordination.
 *
 * <p>IoTDB Edge (running ConfigNode and DataNode inside a single JVM process) is a special form of
 * standalone deployment and enables this mode at process startup before bootstrapping node
 * services.
 */
public final class StandaloneMode {

  public static final String STANDALONE_MODE_PROPERTY = "iotdb.standalone.mode";

  private static volatile boolean enabled = Boolean.getBoolean(STANDALONE_MODE_PROPERTY);

  private StandaloneMode() {
    // utility class
  }

  public static boolean isEnabled() {
    return enabled;
  }

  public static void enable() {
    enabled = true;
  }

  @TestOnly
  public static void setEnabledForTest(boolean standalone) {
    enabled = standalone;
  }
}
