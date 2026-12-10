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

/**
 * The contract of an audit event type.
 *
 * <p>The built-in audit event types are defined by the {@link AuditEventType} enum. Extensions that
 * need additional event types can implement this interface and use their implementation wherever an
 * audit event is recorded (for example, by subclassing {@link AuditLogFields}) without modifying
 * the built-in enum.
 *
 * <p>The name returned by {@link #getName()} is the value persisted in the audit log's {@code
 * audit_event_type} field. All built-in event types keep using their enum name, so the audit output
 * of existing event types is unchanged.
 */
public interface IAuditEventType {

  /**
   * The stable name of this audit event type. Must not be {@code null}; it is written to the audit
   * log as-is.
   */
  String getName();
}
