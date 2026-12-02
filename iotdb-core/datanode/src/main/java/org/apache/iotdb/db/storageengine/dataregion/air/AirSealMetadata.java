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

package org.apache.iotdb.db.storageengine.dataregion.air;

import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Seal metadata that AIR's hybrid seal records in the resource of a TsFile, so that a training
 * consumer can tell how each file was sealed:
 *
 * <ul>
 *   <li>{@code trigger}: the trigger that sealed the file, see {@link AirSealTrigger};
 *   <li>{@code graceMs} and {@code timeoutMs}: the grace period and the timeout in force when the
 *       file was sealed, in ms;
 *   <li>{@code lateWrite}: whether the file is an unsequence file opened after its time partition
 *       had been sealed, so that it only holds late writes.
 * </ul>
 *
 * <p>The metadata is persisted in the .resource file. Followers regenerate the resources of the
 * TsFiles they receive, so the leader also sends the metadata along with each sealed TsFile.
 */
public final class AirSealMetadata {

  private static final String TRIGGER_KEY = "air.seal.trigger";
  private static final String GRACE_MS_KEY = "air.seal.grace_ms";
  private static final String TIMEOUT_MS_KEY = "air.seal.timeout_ms";
  private static final String LATE_WRITE_KEY = "air.seal.late_write";

  /** Metadata of an unsequence file that receives late writes and has not been sealed yet. */
  public static final AirSealMetadata OPEN_LATE_WRITE_FILE =
      new AirSealMetadata(AirSealTrigger.NONE, -1L, -1L, true);

  private final AirSealTrigger trigger;
  private final long graceMs;
  private final long timeoutMs;
  private final boolean lateWrite;

  public AirSealMetadata(AirSealTrigger trigger, long graceMs, long timeoutMs, boolean lateWrite) {
    this.trigger = Objects.requireNonNull(trigger);
    this.graceMs = graceMs;
    this.timeoutMs = timeoutMs;
    this.lateWrite = lateWrite;
  }

  public AirSealTrigger getTrigger() {
    return trigger;
  }

  public long getGraceMs() {
    return graceMs;
  }

  public long getTimeoutMs() {
    return timeoutMs;
  }

  public boolean isLateWrite() {
    return lateWrite;
  }

  public void serialize(OutputStream outputStream) throws IOException {
    ReadWriteIOUtils.write(trigger.getType(), outputStream);
    ReadWriteIOUtils.write(graceMs, outputStream);
    ReadWriteIOUtils.write(timeoutMs, outputStream);
    ReadWriteIOUtils.write(lateWrite, outputStream);
  }

  public static AirSealMetadata deserialize(InputStream inputStream) throws IOException {
    final AirSealTrigger trigger =
        AirSealTrigger.deserialize(ReadWriteIOUtils.readByte(inputStream));
    final long graceMs = ReadWriteIOUtils.readLong(inputStream);
    final long timeoutMs = ReadWriteIOUtils.readLong(inputStream);
    final boolean lateWrite = ReadWriteIOUtils.readBoolean(inputStream);
    return new AirSealMetadata(trigger, graceMs, timeoutMs, lateWrite);
  }

  /** Encodes the metadata as parameters of the request that transfers the sealed TsFile. */
  public Map<String, String> toTransferParameters() {
    final Map<String, String> parameters = new HashMap<>();
    parameters.put(TRIGGER_KEY, trigger.name());
    parameters.put(GRACE_MS_KEY, Long.toString(graceMs));
    parameters.put(TIMEOUT_MS_KEY, Long.toString(timeoutMs));
    parameters.put(LATE_WRITE_KEY, Boolean.toString(lateWrite));
    return parameters;
  }

  /**
   * Decodes the metadata from the parameters of a transfer request. Returns null if the parameters
   * carry no seal metadata.
   */
  public static AirSealMetadata fromTransferParameters(Map<String, String> parameters) {
    if (parameters == null || !parameters.containsKey(TRIGGER_KEY)) {
      return null;
    }
    return new AirSealMetadata(
        AirSealTrigger.valueOf(parameters.get(TRIGGER_KEY)),
        Long.parseLong(parameters.getOrDefault(GRACE_MS_KEY, "-1")),
        Long.parseLong(parameters.getOrDefault(TIMEOUT_MS_KEY, "-1")),
        Boolean.parseBoolean(parameters.get(LATE_WRITE_KEY)));
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final AirSealMetadata that = (AirSealMetadata) o;
    return graceMs == that.graceMs
        && timeoutMs == that.timeoutMs
        && lateWrite == that.lateWrite
        && trigger == that.trigger;
  }

  @Override
  public int hashCode() {
    return Objects.hash(trigger, graceMs, timeoutMs, lateWrite);
  }

  @Override
  public String toString() {
    return "AirSealMetadata{trigger="
        + trigger
        + ", graceMs="
        + graceMs
        + ", timeoutMs="
        + timeoutMs
        + ", lateWrite="
        + lateWrite
        + '}';
  }
}
