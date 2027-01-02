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

package org.apache.iotdb.db.queryengine.plan.statement.metadata.template;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.db.schemaengine.template.ClusterTemplateManager;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DeactivateTemplateStatementTest {

  @Test
  public void testTemplateNotFoundStatusIsMatchedPrecisely() {
    final String templateName = "absent_template";
    final String missingTemplateMessage = "Template " + templateName + " does not exist";

    assertTrue(
        ClusterTemplateManager.isTemplateNotFoundStatus(
            new TSStatus(TSStatusCode.UNDEFINED_TEMPLATE.getStatusCode())
                .setMessage("Undefined template name: absent_template"),
            templateName));
    assertTrue(
        ClusterTemplateManager.isTemplateNotFoundStatus(
            new TSStatus(TSStatusCode.METADATA_ERROR.getStatusCode())
                .setMessage(missingTemplateMessage),
            templateName));
    assertFalse(
        ClusterTemplateManager.isTemplateNotFoundStatus(
            new TSStatus(TSStatusCode.METADATA_ERROR.getStatusCode())
                .setMessage("Other metadata error"),
            templateName));
    assertFalse(
        ClusterTemplateManager.isTemplateNotFoundStatus(
            new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                .setMessage(missingTemplateMessage),
            templateName));
    assertFalse(
        ClusterTemplateManager.isTemplateNotFoundStatus(
            new TSStatus(TSStatusCode.METADATA_ERROR.getStatusCode())
                .setMessage("Template another_template does not exist"),
            templateName));
  }
}
