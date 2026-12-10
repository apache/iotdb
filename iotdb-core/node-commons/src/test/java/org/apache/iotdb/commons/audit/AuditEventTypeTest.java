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

package org.apache.iotdb.commons.audit;

import org.apache.iotdb.commons.auth.entity.PrivilegeType;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class AuditEventTypeTest {

  @Test
  public void testBuiltInEventTypeNamesAreStable() {
    for (AuditEventType eventType : AuditEventType.values()) {
      assertEquals(eventType.name(), eventType.getName());
      assertEquals(eventType.name(), eventType.toString());
    }
  }

  @Test
  public void testAuditEventTypeImplementsContract() {
    assertTrue(IAuditEventType.class.isAssignableFrom(AuditEventType.class));
  }

  @Test
  public void testResolveBuiltInEventTypeName() {
    assertSame(
        AuditEventType.TRUSTED_CHANNEL_FUNCTION_FAILURE,
        AuditEventType.resolve("TRUSTED_CHANNEL_FUNCTION_FAILURE"));
    assertSame(AuditEventType.LOGIN, AuditEventType.resolve("LOGIN"));
  }

  @Test
  public void testResolveExtensionDefinedEventTypeNamePreservesRawName() {
    final IAuditEventType resolved = AuditEventType.resolve("CUSTOM_EXTENSION_EVENT");
    assertNotNull(resolved);
    assertEquals("CUSTOM_EXTENSION_EVENT", resolved.getName());
  }

  @Test
  public void testResolveNullOrEmptyNameReturnsNull() {
    assertNull(AuditEventType.resolve(null));
    assertNull(AuditEventType.resolve(""));
  }

  @Test
  public void testExtensionDefinedEventTypeFlowsThroughAuditEntity() {
    final IAuditEventType extensionEventType = () -> "CUSTOM_EXTENSION_EVENT";

    final IAuditEntity userEntity =
        new UserEntity(7, "alice", "127.0.0.1").setAuditEventType(extensionEventType);
    assertEquals("CUSTOM_EXTENSION_EVENT", userEntity.getAuditEventType().getName());

    final AuditLogFields auditLogFields =
        new AuditLogFields(
            7,
            "alice",
            "127.0.0.1",
            extensionEventType,
            AuditLogOperation.CONTROL,
            PrivilegeType.WRITE_DATA,
            true,
            "database",
            "insert into root.sg.d(time, s) values(1, 1)");
    assertEquals("CUSTOM_EXTENSION_EVENT", auditLogFields.getAuditEventType().getName());
  }
}
