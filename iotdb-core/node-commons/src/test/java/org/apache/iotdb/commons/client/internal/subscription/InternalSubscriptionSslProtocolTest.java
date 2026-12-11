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

package org.apache.iotdb.commons.client.internal.subscription;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.rpc.RpcSslUtils;
import org.apache.iotdb.session.subscription.consumer.base.AbstractSubscriptionConsumerBuilder;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class InternalSubscriptionSslProtocolTest {

  private final CommonConfig config = CommonDescriptor.getInstance().getConfig();
  private String previousSslProtocol;
  private String previousRpcSslProtocol;

  @Before
  public void saveSslProtocol() {
    previousSslProtocol = config.getSslProtocol();
    previousRpcSslProtocol = RpcSslUtils.getProtocol();
  }

  @After
  public void restoreSslProtocol() {
    config.setSslProtocol(previousSslProtocol);
    RpcSslUtils.configure(previousRpcSslProtocol);
  }

  @Test
  public void internalSubscriptionBuildersUseLocalSslProtocol() throws Exception {
    config.setSslProtocol("TLSv1.2");
    RpcSslUtils.configure(config.getSslProtocol());

    final InternalSubscriptionTableSessionBuilder sessionBuilder =
        new InternalSubscriptionTableSessionBuilder();
    assertNull(sessionBuilder.sslProtocol);

    final Field sslProtocolField =
        AbstractSubscriptionConsumerBuilder.class.getDeclaredField("sslProtocol");
    sslProtocolField.setAccessible(true);
    assertNull(sslProtocolField.get(new InternalSubscriptionTablePullConsumerBuilder()));
    assertEquals("TLSv1.2", RpcSslUtils.resolveProtocol(null));
  }
}
