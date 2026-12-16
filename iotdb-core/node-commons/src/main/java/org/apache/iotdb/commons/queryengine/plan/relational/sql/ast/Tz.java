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

package org.apache.iotdb.commons.queryengine.plan.relational.sql.ast;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.i18n.QueryMessages;

import org.apache.tsfile.utils.RamUsageEstimator;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.List;
import java.util.Objects;

import static java.util.Objects.requireNonNull;
import static org.apache.ratis.thirdparty.com.google.common.base.MoreObjects.toStringHelper;

public class Tz extends Node {

  private static final long INSTANCE_SIZE = RamUsageEstimator.shallowSizeOfInstance(Tz.class);

  private final ZoneId zoneId;

  public Tz(String tzId) {
    super(null);
    this.zoneId = parseZoneId(tzId);
  }

  public Tz(NodeLocation location, String tzId) {
    super(requireNonNull(location, QueryMessages.EXCEPTION_LOCATION_IS_NULL_F134D388));
    this.zoneId = parseZoneId(tzId);
  }

  public ZoneId getZoneId() {
    return zoneId;
  }

  private static ZoneId parseZoneId(String tzId) {
    requireNonNull(tzId, QueryMessages.EXCEPTION_TZ_IS_NULL_EFBAEC33);
    try {
      return ZoneId.of(tzId);
    } catch (DateTimeException e) {
      throw new SemanticException(
          String.format(QueryMessages.EXCEPTION_INVALID_TIME_ZONE_ARG_43D4C03A, tzId));
    }
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((CommonQueryAstVisitor<R, C>) visitor).visitTz(this, context);
  }

  @Override
  public List<? extends Node> getChildren() {
    return List.of();
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(zoneId);
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if ((obj == null) || (getClass() != obj.getClass())) {
      return false;
    }
    Tz o = (Tz) obj;
    return Objects.equals(zoneId, o.zoneId);
  }

  @Override
  public String toString() {
    return toStringHelper(this).add("zoneId", zoneId).toString();
  }

  @Override
  public boolean shallowEquals(Node other) {
    if (!sameClass(this, other)) {
      return false;
    }
    return Objects.equals(zoneId, ((Tz) other).zoneId);
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal())
        + RamUsageEstimator.sizeOf(zoneId.getId());
  }
}
