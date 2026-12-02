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

package org.apache.iotdb.consensus;

import org.apache.iotdb.commons.consensus.iotv2.container.IoTV2GlobalComponentContainer;
import org.apache.iotdb.consensus.config.ConsensusConfig;
import org.apache.iotdb.consensus.pipe.metric.PipeConsensusSyncLagManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.Optional;

public class ConsensusFactory {
  public static final String CONSTRUCT_FAILED_MSG =
      "Construct consensusImpl failed, Please check your consensus className %s";

  public static final String SIMPLE_CONSENSUS = "org.apache.iotdb.consensus.simple.SimpleConsensus";
  public static final String RATIS_CONSENSUS = "org.apache.iotdb.consensus.ratis.RatisConsensus";
  public static final String IOT_CONSENSUS = "org.apache.iotdb.consensus.iot.IoTConsensus";
  public static final String REAL_PIPE_CONSENSUS = "org.apache.iotdb.consensus.pipe.PipeConsensus";
  public static final String IOT_CONSENSUS_V2 = "org.apache.iotdb.consensus.iot.IoTConsensusV2";
  public static final String IOT_CONSENSUS_V2_BATCH_MODE = "batch";
  public static final String IOT_CONSENSUS_V2_STREAM_MODE = "stream";

  /**
   * AIR replication for data regions: IoTConsensusV2 in batch mode plus the hybrid seal of the
   * storage engine. Nodes normalize this class name to {@link #IOT_CONSENSUS_V2} when they load the
   * configuration (see {@link #normalizeDataRegionConsensusProtocolClass(String)}), and only use it
   * to create the consensus instance.
   */
  public static final String AIR_REPLICATION = "org.apache.iotdb.consensus.air.AirReplication";

  private static final Logger logger = LoggerFactory.getLogger(ConsensusFactory.class);

  private ConsensusFactory() {
    throw new IllegalStateException("Utility class ConsensusFactory");
  }

  /** Returns whether the given consensus protocol class selects AIR replication. */
  public static boolean isAirReplication(String className) {
    return AIR_REPLICATION.equals(className);
  }

  /**
   * Returns the protocol class that the nodes branch on. AIR replication runs IoTConsensusV2, so it
   * is normalized to {@link #IOT_CONSENSUS_V2}; any other class is returned unchanged.
   */
  public static String normalizeDataRegionConsensusProtocolClass(String className) {
    return isAirReplication(className) ? IOT_CONSENSUS_V2 : className;
  }

  public static Optional<IConsensus> getConsensusImpl(
      String className, ConsensusConfig config, IStateMachine.Registry registry) {
    try {
      // special judge for IoTConsensusV2 and for AirReplication, which is built on it
      if (className.equals(IOT_CONSENSUS_V2) || isAirReplication(className)) {
        if (className.equals(IOT_CONSENSUS_V2)) {
          className = REAL_PIPE_CONSENSUS;
        }
        // initialize iotConsensusV2's thrift component
        IoTV2GlobalComponentContainer.build();
        // initialize iotConsensusV2's metric component
        PipeConsensusSyncLagManager.build();
      }
      Class<?> executor = Class.forName(className);
      Constructor<?> executorConstructor =
          executor.getDeclaredConstructor(ConsensusConfig.class, IStateMachine.Registry.class);
      executorConstructor.setAccessible(true);
      return Optional.of((IConsensus) executorConstructor.newInstance(config, registry));
    } catch (ClassNotFoundException
        | NoSuchMethodException
        | InstantiationException
        | IllegalAccessException
        | InvocationTargetException e) {
      logger.error("Couldn't Construct IConsensus class: {}", className, e);
    }
    return Optional.empty();
  }
}
