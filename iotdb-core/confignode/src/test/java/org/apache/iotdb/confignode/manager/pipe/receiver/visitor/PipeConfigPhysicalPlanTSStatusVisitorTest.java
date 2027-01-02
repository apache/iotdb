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

package org.apache.iotdb.confignode.manager.pipe.receiver.visitor;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.confignode.consensus.request.write.template.CommitSetSchemaTemplatePlan;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class PipeConfigPhysicalPlanTSStatusVisitorTest {

  private final PipeConfigPhysicalPlanTSStatusVisitor visitor =
      new PipeConfigPhysicalPlanTSStatusVisitor();

  @Test
  public void testMissingTemplateIsUserConflictForMetadataError() {
    final CommitSetSchemaTemplatePlan plan = new CommitSetSchemaTemplatePlan("absent", "root.sg");
    final TSStatus status =
        new TSStatus(TSStatusCode.METADATA_ERROR.getStatusCode())
            .setMessage("Template absent does not exist");

    assertEquals(
        TSStatusCode.PIPE_RECEIVER_USER_CONFLICT_EXCEPTION.getStatusCode(),
        visitor.visitCommitSetSchemaTemplate(plan, status).getCode());
  }

  @Test
  public void testUndefinedTemplateIsUserConflict() {
    final CommitSetSchemaTemplatePlan plan = new CommitSetSchemaTemplatePlan("absent", "root.sg");
    final TSStatus status =
        new TSStatus(TSStatusCode.UNDEFINED_TEMPLATE.getStatusCode())
            .setMessage("Undefined template name: absent");

    assertEquals(
        TSStatusCode.PIPE_RECEIVER_USER_CONFLICT_EXCEPTION.getStatusCode(),
        visitor.visitCommitSetSchemaTemplate(plan, status).getCode());
  }
}
