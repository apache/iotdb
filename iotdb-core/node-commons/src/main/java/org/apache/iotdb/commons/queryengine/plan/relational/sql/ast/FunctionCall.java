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

import org.apache.iotdb.commons.i18n.QueryMessages;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

public class FunctionCall extends Expression {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(FunctionCall.class);

  private final QualifiedName name;
  private final Optional<Window> window;
  private final boolean distinct;
  private final Optional<ProcessingMode> processingMode;
  private final List<Expression> arguments;
  private final Optional<NullTreatment> nullTreatment;

  // The effective time zone of the query layer this call belongs to; only time zone sensitive
  // functions are bound by the planner. Empty means the session time zone applies.
  private final Optional<ZoneId> timeZone;

  public FunctionCall(QualifiedName name, List<Expression> arguments) {
    this(name, false, Optional.empty(), arguments, Optional.empty());
  }

  public FunctionCall(QualifiedName name, boolean distinct, List<Expression> arguments) {
    this(name, distinct, Optional.empty(), arguments, Optional.empty());
  }

  public FunctionCall(
      QualifiedName name, Optional<ProcessingMode> processingMode, List<Expression> arguments) {
    this(name, false, processingMode, arguments, Optional.empty());
  }

  public FunctionCall(
      QualifiedName name,
      boolean distinct,
      Optional<ProcessingMode> processingMode,
      List<Expression> arguments) {
    this(name, distinct, processingMode, arguments, Optional.empty());
  }

  public FunctionCall(
      QualifiedName name, boolean distinct, List<Expression> arguments, Optional<ZoneId> timeZone) {
    this(name, distinct, Optional.empty(), arguments, timeZone);
  }

  public FunctionCall(
      QualifiedName name,
      boolean distinct,
      Optional<ProcessingMode> processingMode,
      List<Expression> arguments,
      Optional<ZoneId> timeZone) {
    super(null);
    this.name = requireNonNull(name, QueryMessages.EXCEPTION_NAME_IS_NULL_C8B35959);
    this.window = Optional.empty();
    this.nullTreatment = Optional.empty();
    this.distinct = distinct;
    this.processingMode =
        requireNonNull(processingMode, QueryMessages.EXCEPTION_PROCESSINGMODE_IS_NULL_F4D8AE91);
    this.arguments = requireNonNull(arguments, QueryMessages.EXCEPTION_ARGUMENTS_IS_NULL_B1F6D4F2);
    this.timeZone = requireNonNull(timeZone, QueryMessages.EXCEPTION_TZ_IS_NULL_EFBAEC33);
  }

  public FunctionCall(NodeLocation location, QualifiedName name, List<Expression> arguments) {
    this(location, name, false, Optional.empty(), arguments);
  }

  public FunctionCall(
      NodeLocation location,
      QualifiedName name,
      boolean distinct,
      Optional<ProcessingMode> processingMode,
      List<Expression> arguments) {
    super(requireNonNull(location, QueryMessages.EXCEPTION_LOCATION_IS_NULL_F134D388));
    this.name = requireNonNull(name, QueryMessages.EXCEPTION_NAME_IS_NULL_C8B35959);
    this.window = Optional.empty();
    this.nullTreatment = Optional.empty();
    this.distinct = distinct;
    this.processingMode =
        requireNonNull(processingMode, QueryMessages.EXCEPTION_PROCESSINGMODE_IS_NULL_F4D8AE91);
    this.arguments = requireNonNull(arguments, QueryMessages.EXCEPTION_ARGUMENTS_IS_NULL_B1F6D4F2);
    this.timeZone = Optional.empty();
  }

  public FunctionCall(
      NodeLocation location,
      QualifiedName name,
      Optional<Window> window,
      Optional<NullTreatment> nullTreatment,
      boolean distinct,
      List<Expression> arguments) {
    super(requireNonNull(location, QueryMessages.EXCEPTION_LOCATION_IS_NULL_F134D388));

    this.name = name;
    this.window = window;
    this.nullTreatment = nullTreatment;
    this.distinct = distinct;
    this.processingMode = Optional.empty();
    this.arguments = arguments;
    this.timeZone = Optional.empty();
  }

  public FunctionCall(
      NodeLocation location,
      QualifiedName name,
      Optional<Window> window,
      Optional<NullTreatment> nullTreatment,
      boolean distinct,
      Optional<ProcessingMode> processingMode,
      List<Expression> arguments) {
    super(requireNonNull(location, QueryMessages.EXCEPTION_LOCATION_IS_NULL_F134D388));

    this.name = name;
    this.window = window;
    this.nullTreatment = nullTreatment;
    this.distinct = distinct;
    this.processingMode =
        requireNonNull(processingMode, QueryMessages.EXCEPTION_PROCESSINGMODE_IS_NULL_F4D8AE91);
    this.arguments = arguments;
    this.timeZone = Optional.empty();
  }

  public QualifiedName getName() {
    return name;
  }

  public boolean isDistinct() {
    return distinct;
  }

  public Optional<ProcessingMode> getProcessingMode() {
    return processingMode;
  }

  public List<Expression> getArguments() {
    return arguments;
  }

  public Optional<Window> getWindow() {
    return window;
  }

  public Optional<NullTreatment> getNullTreatment() {
    return nullTreatment;
  }

  public Optional<ZoneId> getTimeZone() {
    return timeZone;
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((CommonQueryAstVisitor<R, C>) visitor).visitFunctionCall(this, context);
  }

  @Override
  public List<Node> getChildren() {
    ImmutableList.Builder<Node> nodes = ImmutableList.builder();
    nodes.addAll(arguments);
    window.ifPresent(window -> nodes.add((Node) window));
    return nodes.build();
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if ((obj == null) || (getClass() != obj.getClass())) {
      return false;
    }
    FunctionCall o = (FunctionCall) obj;
    return Objects.equals(name, o.name)
        && Objects.equals(window, o.window)
        && Objects.equals(nullTreatment, o.nullTreatment)
        && Objects.equals(distinct, o.distinct)
        && Objects.equals(processingMode, o.processingMode)
        && Objects.equals(arguments, o.arguments)
        && Objects.equals(timeZone, o.timeZone);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, window, nullTreatment, distinct, processingMode, arguments, timeZone);
  }

  public enum NullTreatment {
    IGNORE,
    RESPECT
  }

  @Override
  public boolean shallowEquals(Node other) {
    if (!sameClass(this, other)) {
      return false;
    }

    FunctionCall otherFunction = (FunctionCall) other;

    return name.equals(otherFunction.name)
        && window.isPresent() == otherFunction.window.isPresent()
        && nullTreatment.equals(otherFunction.nullTreatment)
        && distinct == otherFunction.distinct
        && processingMode.equals(otherFunction.processingMode)
        && Objects.equals(timeZone, otherFunction.timeZone);
  }

  // =============== serialize =================
  @Override
  public TableExpressionType getExpressionType() {
    return TableExpressionType.FUNCTION_CALL;
  }

  @Override
  public void serialize(ByteBuffer buffer) {
    this.name.serialize(buffer);
    ReadWriteIOUtils.write(this.distinct, buffer);
    ReadWriteIOUtils.write(arguments.size(), buffer);
    for (Expression argument : arguments) {
      Expression.serialize(argument, buffer);
    }

    if (nullTreatment.isPresent()) {
      ReadWriteIOUtils.write((byte) 1, buffer);
      ReadWriteIOUtils.write((byte) nullTreatment.get().ordinal(), buffer);
    } else {
      ReadWriteIOUtils.write((byte) 0, buffer);
    }

    if (window.isPresent()) {
      ReadWriteIOUtils.write((byte) 1, buffer);
      // Window type
      if (window.get() instanceof WindowReference) {
        ReadWriteIOUtils.write((byte) 0, buffer);
      } else {
        ReadWriteIOUtils.write((byte) 1, buffer);
      }
      window.get().serialize(buffer);
    } else {
      ReadWriteIOUtils.write((byte) 0, buffer);
    }

    if (processingMode.isPresent()) {
      ReadWriteIOUtils.write(true, buffer);
      ProcessingMode mode = processingMode.get();
      ReadWriteIOUtils.write(mode.getMode().name(), buffer);
    } else {
      ReadWriteIOUtils.write(false, buffer);
    }

    if (timeZone.isPresent()) {
      ReadWriteIOUtils.write(true, buffer);
      ReadWriteIOUtils.write(timeZone.get().getId(), buffer);
    } else {
      ReadWriteIOUtils.write(false, buffer);
    }
  }

  @Override
  public void serialize(DataOutputStream stream) throws IOException {
    this.name.serialize(stream);
    ReadWriteIOUtils.write(this.distinct, stream);
    ReadWriteIOUtils.write(arguments.size(), stream);
    for (Expression argument : arguments) {
      Expression.serialize(argument, stream);
    }

    if (nullTreatment.isPresent()) {
      ReadWriteIOUtils.write((byte) 1, stream);
      ReadWriteIOUtils.write((byte) nullTreatment.get().ordinal(), stream);
    } else {
      ReadWriteIOUtils.write((byte) 0, stream);
    }

    if (window.isPresent()) {
      ReadWriteIOUtils.write((byte) 1, stream);
      // Window type
      if (window.get() instanceof WindowReference) {
        ReadWriteIOUtils.write((byte) 0, stream);
      } else {
        ReadWriteIOUtils.write((byte) 1, stream);
      }
      window.get().serialize(stream);
    } else {
      ReadWriteIOUtils.write((byte) 0, stream);
    }

    if (processingMode.isPresent()) {
      ReadWriteIOUtils.write(true, stream);
      ProcessingMode mode = processingMode.get();
      ReadWriteIOUtils.write(mode.getMode().name(), stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }

    if (timeZone.isPresent()) {
      ReadWriteIOUtils.write(true, stream);
      ReadWriteIOUtils.write(timeZone.get().getId(), stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }
  }

  public FunctionCall(ByteBuffer byteBuffer) {
    super(null);
    this.name = QualifiedName.deserialize(byteBuffer);
    this.distinct = ReadWriteIOUtils.readBool(byteBuffer);
    int size = ReadWriteIOUtils.readInt(byteBuffer);
    this.arguments = new ArrayList<>(size);
    while (size-- > 0) {
      arguments.add(Expression.deserialize(byteBuffer));
    }

    if (ReadWriteIOUtils.readByte(byteBuffer) == 1) {
      this.nullTreatment =
          Optional.of(NullTreatment.values()[ReadWriteIOUtils.readByte(byteBuffer)]);
    } else {
      this.nullTreatment = Optional.empty();
    }

    if (ReadWriteIOUtils.readByte(byteBuffer) == 1) {
      // Window type
      if (ReadWriteIOUtils.readByte(byteBuffer) == 0) {
        this.window = Optional.of(new WindowReference(byteBuffer));
      } else {
        this.window = Optional.of(new WindowSpecification(byteBuffer));
      }
    } else {
      this.window = Optional.empty();
    }

    boolean hasProcessingMode = ReadWriteIOUtils.readBool(byteBuffer);
    if (hasProcessingMode) {
      String modeName = ReadWriteIOUtils.readString(byteBuffer);
      ProcessingMode.Mode mode = ProcessingMode.Mode.valueOf(modeName);
      this.processingMode = Optional.of(new ProcessingMode(null, mode));
    } else {
      this.processingMode = Optional.empty();
    }

    this.timeZone =
        ReadWriteIOUtils.readBool(byteBuffer)
            ? Optional.of(ZoneId.of(ReadWriteIOUtils.readString(byteBuffer)))
            : Optional.empty();
  }

  @Override
  public long ramBytesUsed() {
    long size = INSTANCE_SIZE;
    size += AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal());
    size += name == null ? 0L : name.ramBytesUsed();
    size += AstMemoryEstimationHelper.getEstimatedSizeOfNodeList(arguments);
    size += 3 * AstMemoryEstimationHelper.OPTIONAL_INSTANCE_SIZE;
    if (window.isPresent()) {
      Window windowValue = window.get();
      if (windowValue instanceof Node) {
        size += ((Node) windowValue).ramBytesUsed();
      }
    }
    size +=
        AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(processingMode.orElse(null));
    if (timeZone.isPresent()) {
      size += RamUsageEstimator.sizeOf(timeZone.get().getId());
    }
    return size;
  }
}
