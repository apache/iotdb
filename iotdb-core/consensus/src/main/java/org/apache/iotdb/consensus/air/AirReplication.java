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

package org.apache.iotdb.consensus.air;

import org.apache.iotdb.consensus.IStateMachine;
import org.apache.iotdb.consensus.config.ConsensusConfig;
import org.apache.iotdb.consensus.pipe.PipeConsensus;

/**
 * AIR replication for data regions.
 *
 * <p>AIR replicates time partitions as sealed TsFiles: once the storage engine seals a TsFile, the
 * leader pushes it to the followers. The replication itself is IoTConsensusV2 in batch mode, whose
 * consensus pipes transfer sealed TsFiles only, so this class reuses {@link PipeConsensus}
 * unchanged. What AIR adds lives in the storage engine: the hybrid seal, which decides when a time
 * partition is sealed (an event-time watermark with a grace period, plus a wall-clock timeout as
 * fallback), and the seal metadata recorded in the resource of every TsFile it seals.
 *
 * <p>When {@code data_region_consensus_protocol_class} is set to {@link
 * org.apache.iotdb.consensus.ConsensusFactory#AIR_REPLICATION}, the nodes normalize it to
 * IoTConsensusV2 in batch mode with the hybrid seal enabled, so every code path that branches on
 * the protocol class behaves as for IoTConsensusV2. Only the consensus instance itself is created
 * from this class.
 */
public class AirReplication extends PipeConsensus {

  public AirReplication(ConsensusConfig config, IStateMachine.Registry registry) {
    super(config, registry);
  }
}
