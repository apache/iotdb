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
package org.apache.iotdb.confignode.conf;

import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.consensus.ConsensusFactory;

import org.junit.Test;

import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class ConfigNodeDescriptorTest {

  @Test
  public void testSchemaRegionConsensusProtocolIsAlwaysValidated() throws IOException {
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("strict_config_validation", "false");
    for (final String invalidProtocol :
        new String[] {
          ConsensusFactory.IOT_CONSENSUS, "org.apache.iotdb.consensus.invalid.InvalidConsensus"
        }) {
      properties.setProperty("schema_region_consensus_protocol_class", invalidProtocol);
      assertThrows(
          IOException.class,
          () ->
              ConfigNodeDescriptor.loadSchemaRegionConsensusProtocolClass(
                  properties, ConsensusFactory.RATIS_CONSENSUS));
    }

    for (final String validProtocol :
        new String[] {ConsensusFactory.SIMPLE_CONSENSUS, ConsensusFactory.RATIS_CONSENSUS}) {
      properties.setProperty("schema_region_consensus_protocol_class", validProtocol);
      assertEquals(
          validProtocol,
          ConfigNodeDescriptor.loadSchemaRegionConsensusProtocolClass(
              properties, ConsensusFactory.RATIS_CONSENSUS));
    }
  }

  @Test
  public void testMalformedRegionGroupIntegerUsesLocalizedMessage() {
    final ConfigNodeDescriptor descriptor = ConfigNodeDescriptor.getInstance();
    for (final String key :
        new String[] {"schema_region_per_data_node", "data_region_per_data_node"}) {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty(key, "invalid");
      properties.markStrictlyValidated(key);

      final IOException exception =
          assertThrows(IOException.class, () -> descriptor.loadHotModifiedProps(properties));
      assertEquals(
          String.format(
              ConfigNodeMessages.EXCEPTION_ARG_SHOULD_BE_AN_INTEGER_BUT_WAS_ARG_56B5D91B,
              key,
              "invalid"),
          exception.getMessage());
    }
  }
}
