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

package org.apache.iotdb.db.queryengine.plan.execution.config.session;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.PreparedStatementInfo;

/** Helper for prepared statement registration/unregistration. */
public class PreparedStatementHelper {

  private PreparedStatementHelper() {}

  /**
   * Validates that the statement is a supported query statement for PREPARE.
   *
   * @param sql the statement to validate
   * @throws SemanticException if {@code sql} is not a {@link Query}
   */
  public static void validatePreparedStatement(Statement sql) {
    if (!(sql instanceof Query)) {
      throw new SemanticException(
          DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1);
    }
  }

  /** Registers a prepared statement in the session. */
  public static PreparedStatementInfo register(
      IClientSession session, String statementName, Statement sql) {
    validatePreparedStatement(sql);
    if (session.getPreparedStatement(statementName) != null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.PREPARED_STATEMENT_S_ALREADY_EXISTS, statementName));
    }

    long memorySizeInBytes = sql.ramBytesUsed();

    PreparedStatementMemoryManager.getInstance().allocate(statementName, memorySizeInBytes);

    PreparedStatementInfo info = new PreparedStatementInfo(statementName, sql, memorySizeInBytes);
    session.addPreparedStatement(statementName, info);

    return info;
  }

  /** Unregisters a prepared statement from the session. */
  public static void unregister(IClientSession session, String statementName) {
    PreparedStatementInfo removedInfo = session.removePreparedStatement(statementName);
    if (removedInfo == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.PREPARED_STATEMENT_S_DOES_NOT_EXIST, statementName));
    }

    PreparedStatementMemoryManager.getInstance().release(removedInfo.getMemorySizeInBytes());
  }
}
