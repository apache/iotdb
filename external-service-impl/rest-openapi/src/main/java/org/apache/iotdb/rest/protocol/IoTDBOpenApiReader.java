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
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.core.util.Yaml;
import io.swagger.v3.oas.integration.api.OpenAPIConfiguration;
import io.swagger.v3.oas.integration.api.OpenApiReader;
import io.swagger.v3.oas.models.OpenAPI;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Set;

/** Builds the served document from the same contracts that generate the JAX-RS interfaces. */
public class IoTDBOpenApiReader implements OpenApiReader {
  private static final String SCHEMA_REF = "#/components/schemas/";

  @Override
  public void setConfiguration(OpenAPIConfiguration configuration) {
    // The packaged contracts define the API independently of resource scanning.
  }

  @Override
  public OpenAPI read(Set<Class<?>> classes, Map<String, Object> resources) {
    OpenAPI api = load("common", "");
    // Use the origin serving the document, not the example localhost server in the specs.
    api.setServers(null);
    merge(api, "v1", "TreeV1");
    merge(api, "v2", "TreeV2");
    merge(api, "table_v1", "TableV1");
    return api;
  }

  private static void merge(OpenAPI api, String version, String prefix) {
    OpenAPI part = load(version, prefix);
    part.getComponents()
        .getSchemas()
        .forEach((name, schema) -> api.getComponents().addSchemas(prefix + name, schema));
    part.getPaths()
        .forEach(
            (path, item) -> {
              item.readOperations()
                  .forEach(op -> op.setOperationId(prefix + "_" + op.getOperationId()));
              api.path(path, item);
            });
  }

  private static OpenAPI load(String version, String prefix) {
    String resource = "/openapi3/iotdb_rest_" + version + ".yaml";
    try (InputStream input = IoTDBOpenApiReader.class.getResourceAsStream(resource)) {
      if (input == null) {
        throw new IOException(resource);
      }
      JsonNode document = Yaml.mapper().readTree(input);
      // Qualify local references before merging: e.g. table and tree SQL have different fields.
      for (JsonNode parent : document.findParents("$ref")) {
        String ref = parent.get("$ref").asText();
        if (ref.startsWith(SCHEMA_REF)) {
          ((ObjectNode) parent)
              .put("$ref", SCHEMA_REF + prefix + ref.substring(SCHEMA_REF.length()));
        }
      }
      return Yaml.mapper().treeToValue(document, OpenAPI.class);
    } catch (IOException e) {
      throw new UncheckedIOException(resource, e);
    }
  }
}
