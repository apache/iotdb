/**
* Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "ColumnDecoder.h"

#include "Column.h"

std::vector<bool> deserializeNullIndicators(MyStringBuffer& buffer, int32_t positionCount) {
  uint8_t mayHaveNullByte = buffer.getChar();

  bool mayHaveNull = mayHaveNullByte != 0;
  if (!mayHaveNull) {
    return {};
  }

  return deserializeBooleanArray(buffer, positionCount);
}

std::vector<bool> deserializeBooleanArray(MyStringBuffer& buffer, int32_t size) {
  const int32_t packedSize = (size + 7) / 8;
  std::vector<uint8_t> packedBytes(packedSize);
  for (int i = 0; i < packedSize; i++) {
    packedBytes[i] = buffer.getChar();
  }

  std::vector<bool> output(size);
  int currentByte = 0;
  const int fullGroups = size & ~0b111;

  for (int pos = 0; pos < fullGroups; pos += 8) {
    const uint8_t b = packedBytes[currentByte++];
    output[pos + 0] = (b & 0b10000000) != 0;
    output[pos + 1] = (b & 0b01000000) != 0;
    output[pos + 2] = (b & 0b00100000) != 0;
    output[pos + 3] = (b & 0b00010000) != 0;
    output[pos + 4] = (b & 0b00001000) != 0;
    output[pos + 5] = (b & 0b00000100) != 0;
    output[pos + 6] = (b & 0b00000010) != 0;
    output[pos + 7] = (b & 0b00000001) != 0;
  }

  if ((size & 0b111) > 0) {
    const uint8_t b = packedBytes.back();
    uint8_t mask = 0b10000000;

    for (int pos = fullGroups; pos < size; pos++) {
      output[pos] = (b & mask) != 0;
      mask >>= 1;
    }
  }

  return output;
}

std::unique_ptr<Column> BaseColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                      TSDataType::TSDataType dataType,
                                                      int32_t positionCount) {
  return nullptr;
}

std::unique_ptr<Column> Int32ArrayColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                            TSDataType::TSDataType dataType,
                                                            int32_t positionCount) {
  auto nullIndicators = deserializeNullIndicators(buffer, positionCount);

  switch (dataType) {
  case TSDataType::INT32:
  case TSDataType::DATE: {
    std::vector<int32_t> intValues(positionCount);
    for (int32_t i = 0; i < positionCount; i++) {
      if (!nullIndicators.empty() && nullIndicators[i])
        continue;
      intValues[i] = buffer.getInt();
    }
    return std::unique_ptr<IntColumn>(new IntColumn(0, positionCount, nullIndicators, intValues));
  }
  case TSDataType::FLOAT: {
    std::vector<float> floatValues(positionCount);
    for (int32_t i = 0; i < positionCount; i++) {
      if (!nullIndicators.empty() && nullIndicators[i])
        continue;
      floatValues[i] = buffer.getFloat();
    }
    return std::unique_ptr<FloatColumn>(
        new FloatColumn(0, positionCount, nullIndicators, floatValues));
  }
  default:
    throw IoTDBException("Invalid data type for Int32ArrayColumnDecoder");
  }
}

std::unique_ptr<Column> Int64ArrayColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                            TSDataType::TSDataType dataType,
                                                            int32_t positionCount) {
  auto nullIndicators = deserializeNullIndicators(buffer, positionCount);

  switch (dataType) {
  case TSDataType::INT64:
  case TSDataType::TIMESTAMP: {
    std::vector<int64_t> values(positionCount);
    for (int32_t i = 0; i < positionCount; i++) {
      if (!nullIndicators.empty() && nullIndicators[i])
        continue;
      values[i] = buffer.getInt64();
    }
    return std::unique_ptr<LongColumn>(new LongColumn(0, positionCount, nullIndicators, values));
  }
  case TSDataType::DOUBLE: {
    std::vector<double> values(positionCount);
    for (int32_t i = 0; i < positionCount; i++) {
      if (!nullIndicators.empty() && nullIndicators[i])
        continue;
      values[i] = buffer.getDouble();
    }
    return std::unique_ptr<DoubleColumn>(
        new DoubleColumn(0, positionCount, nullIndicators, values));
  }
  default:
    throw IoTDBException("Invalid data type for Int64ArrayColumnDecoder");
  }
}

std::unique_ptr<Column> ByteArrayColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                           TSDataType::TSDataType dataType,
                                                           int32_t positionCount) {
  if (dataType != TSDataType::BOOLEAN) {
    throw IoTDBException("Invalid data type for ByteArrayColumnDecoder");
  }

  auto nullIndicators = deserializeNullIndicators(buffer, positionCount);
  auto values = deserializeBooleanArray(buffer, positionCount);
  return std::unique_ptr<BooleanColumn>(
      new BooleanColumn(0, positionCount, nullIndicators, values));
}

std::unique_ptr<Column> BinaryArrayColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                             TSDataType::TSDataType dataType,
                                                             int32_t positionCount) {
  if (dataType != TSDataType::TEXT) {
    throw IoTDBException("Invalid data type for BinaryArrayColumnDecoder");
  }

  auto nullIndicators = deserializeNullIndicators(buffer, positionCount);
  std::vector<std::shared_ptr<Binary>> values(positionCount);

  for (int32_t i = 0; i < positionCount; i++) {
    if (!nullIndicators.empty() && nullIndicators[i])
      continue;

    int32_t length = buffer.getInt();
    if (length < 0) {
      throw IoTDBException("BinaryArrayColumnDecoder: negative TEXT length");
    }

    std::vector<uint8_t> value(length);
    for (int32_t j = 0; j < length; j++) {
      value[j] = buffer.getChar();
    }

    values[i] = std::make_shared<Binary>(value);
  }

  return std::unique_ptr<BinaryColumn>(new BinaryColumn(0, positionCount, nullIndicators, values));
}

std::unique_ptr<Column> RunLengthColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                           TSDataType::TSDataType dataType,
                                                           int32_t positionCount) {
  uint8_t encodingByte = buffer.getChar();

  auto columnEncoding = static_cast<ColumnEncoding>(encodingByte);
  auto decoder = getColumnDecoder(columnEncoding);

  auto column = decoder->readColumn(buffer, dataType, 1);
  if (!column) {
    throw IoTDBException("Failed to read inner column");
  }
  return std::unique_ptr<RunLengthEncodedColumn>(
      new RunLengthEncodedColumn(move(column), positionCount));
}

std::unique_ptr<Column> VariantColumnDecoder::readColumn(MyStringBuffer& buffer,
                                                         TSDataType::TSDataType dataType,
                                                         int32_t positionCount) {
  if (dataType != TSDataType::VARIANT) {
    throw IoTDBException("Invalid data type for VariantColumnDecoder");
  }
  if (positionCount < 0) {
    throw IoTDBException("VariantColumnDecoder: negative position count");
  }

  constexpr uint8_t kNullMarker = 0xff;
  constexpr uint8_t kEndMarker = 0xfe;
  std::vector<TSDataType::TSDataType> types(positionCount, TSDataType::UNKNOWN);
  std::vector<bool> nulls(positionCount, false);
  std::vector<Field> values(positionCount);
  std::vector<int32_t> groupCounts(6, 0);

  for (int32_t row = 0; row < positionCount; ++row) {
    uint8_t code = static_cast<uint8_t>(buffer.getChar());
    if (code == kNullMarker) {
      nulls[row] = true;
      continue;
    }
    switch (code) {
    case TSDataType::BOOLEAN:
    case TSDataType::INT32:
    case TSDataType::INT64:
    case TSDataType::FLOAT:
    case TSDataType::DOUBLE:
    case TSDataType::TEXT:
    case TSDataType::TIMESTAMP:
    case TSDataType::DATE:
    case TSDataType::BLOB:
    case TSDataType::STRING:
    case TSDataType::OBJECT:
      types[row] = static_cast<TSDataType::TSDataType>(code);
      break;
    default:
      throw IoTDBException("VariantColumnDecoder: invalid row type code " + std::to_string(code));
    }
    int group = 0;
    switch (types[row]) {
    case TSDataType::BOOLEAN:
      group = 0;
      break;
    case TSDataType::INT32:
    case TSDataType::DATE:
      group = 1;
      break;
    case TSDataType::INT64:
    case TSDataType::TIMESTAMP:
      group = 2;
      break;
    case TSDataType::FLOAT:
      group = 3;
      break;
    case TSDataType::DOUBLE:
      group = 4;
      break;
    case TSDataType::TEXT:
    case TSDataType::STRING:
    case TSDataType::BLOB:
    case TSDataType::OBJECT:
      group = 5;
      break;
    default:
      throw IoTDBException("VariantColumnDecoder: unsupported row type");
    }
    groupCounts[group]++;
  }

  std::vector<bool> seen(6, false);
  while (buffer.hasRemaining()) {
    uint8_t groupCode = static_cast<uint8_t>(buffer.getChar());
    if (groupCode == kEndMarker) {
      for (int group = 0; group < 6; ++group) {
        if (groupCounts[group] != 0 && !seen[group]) {
          throw IoTDBException("VariantColumnDecoder: missing value group " +
                               std::to_string(group));
        }
      }
      return std::unique_ptr<Column>(new VariantColumn(positionCount, types, nulls, values));
    }
    if (groupCode > 5 || seen[groupCode]) {
      throw IoTDBException("VariantColumnDecoder: invalid or duplicate value group " +
                           std::to_string(groupCode));
    }
    seen[groupCode] = true;
    int32_t expected = groupCounts[groupCode];
    for (int32_t row = 0; row < positionCount; ++row) {
      if (nulls[row]) {
        continue;
      }
      int rowGroup = 0;
      switch (types[row]) {
      case TSDataType::BOOLEAN:
        rowGroup = 0;
        break;
      case TSDataType::INT32:
      case TSDataType::DATE:
        rowGroup = 1;
        break;
      case TSDataType::INT64:
      case TSDataType::TIMESTAMP:
        rowGroup = 2;
        break;
      case TSDataType::FLOAT:
        rowGroup = 3;
        break;
      case TSDataType::DOUBLE:
        rowGroup = 4;
        break;
      case TSDataType::TEXT:
      case TSDataType::STRING:
      case TSDataType::BLOB:
      case TSDataType::OBJECT:
        rowGroup = 5;
        break;
      default:
        throw IoTDBException("VariantColumnDecoder: unsupported row type");
      }
      if (rowGroup != groupCode) {
        continue;
      }
      Field field(types[row]);
      switch (groupCode) {
      case 0:
        field.boolV = buffer.getBool();
        break;
      case 1: {
        int32_t value = buffer.getInt();
        field.intV = value;
        if (types[row] == TSDataType::DATE) {
          field.dateV = parseIntToDate(value);
        }
        break;
      }
      case 2:
        field.longV = buffer.getInt64();
        break;
      case 3:
        field.floatV = buffer.getFloat();
        break;
      case 4:
        field.doubleV = buffer.getDouble();
        break;
      case 5: {
        std::string value = buffer.getString();
        if (types[row] == TSDataType::OBJECT) {
          value = formatObjectValue(value);
        }
        field.stringV = std::move(value);
        break;
      }
      default:
        throw IoTDBException("VariantColumnDecoder: invalid value group");
      }
      values[row] = std::move(field);
    }
    if (expected == 0) {
      throw IoTDBException("VariantColumnDecoder: unexpected empty value group");
    }
  }
  throw IoTDBException("VariantColumnDecoder: missing end marker");
}
