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

package org.apache.iotdb.confignode.client.sync;

import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;

import org.apache.ratis.util.function.CheckedBiFunction;

import java.util.Objects;

/**
 * Describes a synchronous ConfigNode-to-DataNode request that is not part of the built-in {@link
 * CnToDnSyncRequestType} set.
 *
 * <p>Unlike enum constants registered in {@link SyncDataNodeClientPool#actionMap}, extension
 * request types carry their own action and can be sent through the overloads of {@link
 * SyncDataNodeClientPool#sendSyncRequestToDataNodeWithRetry} and {@link
 * SyncDataNodeClientPool#sendSyncRequestToDataNodeWithGivenRetry} that accept this type.
 */
public final class CnToDnSyncRequestTypeExtension {

  private final String name;
  private final CheckedBiFunction<Object, SyncDataNodeInternalServiceClient, Object, Exception>
      action;

  public CnToDnSyncRequestTypeExtension(
      String name,
      CheckedBiFunction<Object, SyncDataNodeInternalServiceClient, Object, Exception> action) {
    this.name = Objects.requireNonNull(name);
    this.action = Objects.requireNonNull(action);
  }

  Object execute(SyncDataNodeInternalServiceClient client, Object req) throws Exception {
    return action.apply(req, client);
  }

  @Override
  public String toString() {
    return name;
  }
}
