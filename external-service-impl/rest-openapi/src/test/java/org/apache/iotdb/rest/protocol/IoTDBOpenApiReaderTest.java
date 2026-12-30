/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.iotdb.rest.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import io.swagger.v3.core.util.Json;
import io.swagger.v3.oas.models.OpenAPI;
import org.junit.Test;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class IoTDBOpenApiReaderTest {
  @Test
  public void testMergedContracts() {
    OpenAPI api = new IoTDBOpenApiReader().read(Set.of(), Map.of());
    assertNotNull(api.getInfo().getTitle());
    assertTrue(api.getSecurity().get(0).containsKey("basic"));
    assertEquals("basic", api.getComponents().getSecuritySchemes().get("basic").getScheme());
    assertTrue(api.getPaths().get("/ping").getGet().getSecurity().isEmpty());

    Set<String> ids = new HashSet<>();
    api.getPaths()
        .values()
        .forEach(
            path ->
                path.readOperations()
                    .forEach(
                        operation -> {
                          assertNotNull(operation.getOperationId());
                          assertTrue(ids.add(operation.getOperationId()));
                          assertNotNull(
                              operation
                                  .getResponses()
                                  .get("200")
                                  .getContent()
                                  .get("application/json")
                                  .getSchema());
                        }));
    assertEquals(20, ids.size());

    JsonNode document = Json.mapper().valueToTree(api);
    for (JsonNode ref : document.findValues("$ref")) {
      assertFalse(ref.asText(), document.at(ref.asText().substring(1)).isMissingNode());
    }
    assertTrue(requestProperties(document, "/rest/table/v1/query").has("database"));
    assertFalse(requestProperties(document, "/rest/v1/query").has("database"));
    assertFalse(requestProperties(document, "/rest/v2/query").has("database"));
  }

  private static JsonNode requestProperties(JsonNode document, String path) {
    String ref =
        document
            .get("paths")
            .get(path)
            .at("/post/requestBody/content/application~1json/schema/$ref")
            .asText();
    return document.at(ref.substring(1)).get("properties");
  }
}
