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

#include "catch.hpp"
#include "IoTDBRpcDataSet.h"
#include "Session.h"
#include "SessionDataSetFactory.h"
#include <cmath>

#include <atomic>
#include <cstdlib>
#include <ctime>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace std;

TEST_CASE("Session query rejects states without an open connection", "[utils]") {
  SECTION("before open") {
    Session session("127.0.0.1", 6667);
    REQUIRE_THROWS_AS(session.executeQueryStatement("SHOW VERSION"), IoTDBConnectionException);
  }

  SECTION("after failed open") {
    Session session("127.0.0.1", 1);
    REQUIRE_THROWS_AS(session.open(), IoTDBException);
    REQUIRE_THROWS_AS(session.executeQueryStatement("SHOW VERSION"), IoTDBConnectionException);
  }
}

TEST_CASE("SessionUtils filterNullColumns keeps only non-null FIELD columns", "[utils]") {
  vector<pair<string, TSDataType::TSDataType>> schemas = {{"s1", TSDataType::INT32},
                                                          {"s2", TSDataType::INT64},
                                                          {"s3", TSDataType::FLOAT},
                                                          {"s4", TSDataType::DOUBLE},
                                                          {"s5", TSDataType::BOOLEAN}};
  Tablet tablet("root.sg.d1", schemas, 1);
  tablet.timestamps[0] = 1000L;
  tablet.rowSize = 1;
  tablet.addValue("s1", 0, 1);
  tablet.addValue("s3", 0, 1.5f);
  tablet.bitMaps[1].mark(0);
  tablet.bitMaps[3].mark(0);
  tablet.bitMaps[4].mark(0);

  std::shared_ptr<const Tablet> filtered = SessionUtils::filterNullColumns(tablet);
  REQUIRE(filtered != nullptr);
  REQUIRE(filtered.get() != &tablet);
  REQUIRE(filtered.use_count() == 1);
  REQUIRE(filtered->schemas.size() == 2);
  REQUIRE(filtered->schemas[0].first == "s1");
  REQUIRE(filtered->schemas[1].first == "s3");
  REQUIRE(((int*)filtered->values[0])[0] == 1);
  REQUIRE(((float*)filtered->values[1])[0] == Approx(1.5f));
}

TEST_CASE("SessionUtils filterNullColumns returns original when nothing to drop", "[utils]") {
  vector<pair<string, TSDataType::TSDataType>> schemas = {{"s1", TSDataType::INT32}};
  Tablet tablet("root.sg.d1", schemas, 1);
  tablet.timestamps[0] = 1L;
  tablet.rowSize = 1;
  tablet.addValue("s1", 0, 1);

  std::shared_ptr<const Tablet> filtered = SessionUtils::filterNullColumns(tablet);
  REQUIRE(filtered.get() == &tablet);
}

TEST_CASE(
    "SessionUtils filterNullColumns returns nullptr when tree-model FIELD columns are all null",
    "[utils]") {
  vector<pair<string, TSDataType::TSDataType>> schemas = {{"s1", TSDataType::INT32},
                                                          {"s2", TSDataType::INT64}};
  Tablet tablet("root.sg.d1", schemas, 1);
  tablet.timestamps[0] = 2000L;
  tablet.rowSize = 1;
  tablet.bitMaps[0].mark(0);
  tablet.bitMaps[1].mark(0);

  std::shared_ptr<const Tablet> filtered = SessionUtils::filterNullColumns(tablet);
  REQUIRE(filtered == nullptr);
}

TEST_CASE("SessionUtils filterNullColumns keeps TAG when table-model FIELD columns are all null",
          "[utils]") {
  vector<pair<string, TSDataType::TSDataType>> schemas = {
      {"tag1", TSDataType::TEXT}, {"s1", TSDataType::INT32}, {"s2", TSDataType::INT64}};
  vector<ColumnCategory> columnTypes = {ColumnCategory::TAG, ColumnCategory::FIELD,
                                        ColumnCategory::FIELD};
  Tablet tablet("table1", schemas, columnTypes, 1);
  tablet.timestamps[0] = 3000L;
  tablet.rowSize = 1;
  tablet.addValue("tag1", 0, string("d1"));
  tablet.bitMaps[1].mark(0);
  tablet.bitMaps[2].mark(0);

  std::shared_ptr<const Tablet> filtered = SessionUtils::filterNullColumns(tablet);
  REQUIRE(filtered != nullptr);
  REQUIRE(filtered.get() != &tablet);
  REQUIRE(filtered->schemas.size() == 1);
  REQUIRE(filtered->schemas[0].first == "tag1");
  REQUIRE(filtered->columnTypes.size() == 1);
  REQUIRE(filtered->columnTypes[0] == ColumnCategory::TAG);
}

TEST_CASE("SessionUtils filterNullColumns checks active rows when bitmap is maxRowNumber-sized",
          "[utils]") {
  vector<pair<string, TSDataType::TSDataType>> schemas = {{"s1", TSDataType::INT32},
                                                          {"s2", TSDataType::INT64}};
  Tablet tablet("root.sg.d1", schemas, 10);
  tablet.timestamps[0] = 1000L;
  tablet.rowSize = 1;
  tablet.addValue("s1", 0, 1);
  tablet.bitMaps[1].mark(0);

  std::shared_ptr<const Tablet> filtered = SessionUtils::filterNullColumns(tablet);
  REQUIRE(filtered != nullptr);
  REQUIRE(filtered->schemas.size() == 1);
  REQUIRE(filtered->schemas[0].first == "s1");
}

TEST_CASE("BitMap isRangeAllMarked matches per-bit scan and rejects OOB", "[utils]") {
  BitMap bitMap(20);
  for (size_t i = 0; i < 20; i++) {
    if (i % 4 != 2) {
      bitMap.mark(i);
    }
  }
  for (size_t start = 0; start <= 20; start++) {
    for (size_t length = 0; length <= 20 - start; length++) {
      bool allMarked = true;
      for (size_t i = start; i < start + length; i++) {
        allMarked = allMarked && bitMap.isMarked(i);
      }
      REQUIRE(bitMap.isRangeAllMarked(start, length) == allMarked);
    }
  }
  REQUIRE(bitMap.isRangeAllMarked(0, 0));
  REQUIRE_FALSE(bitMap.isRangeAllMarked(0, 21));
  REQUIRE_FALSE(bitMap.isRangeAllMarked(21, 0));

  BitMap empty;
  REQUIRE(empty.isAllMarked());
  BitMap full(8);
  full.markAll();
  REQUIRE(full.isAllMarked());
  full.unmark(7);
  REQUIRE_FALSE(full.isAllMarked());
  REQUIRE(full.isRangeAllMarked(0, 7));
}

namespace {
class LocalQueryClient : public IClientRPCServiceClient {
public:
  LocalQueryClient() : IClientRPCServiceClient(nullptr) {}
  void closeOperation(TSStatus& status, const TSCloseOperationReq&) override {
    status.__set_code(200);
  }
};

std::unique_ptr<SessionDataSet> variantResult(bool rle) {
  MyStringBuffer block;
  block.putInt(1);
  block.putChar(TSDataType::VARIANT);
  block.putInt(3);
  block.putChar(static_cast<char>(ColumnEncoding::Int64Array));
  block.putChar(static_cast<char>(rle ? ColumnEncoding::Rle : ColumnEncoding::Variant));
  block.putBool(false);
  for (int time = 1; time <= 3; ++time)
    block.putInt64(time);
  if (rle)
    block.putChar(static_cast<char>(ColumnEncoding::Variant));
  block.putChar(TSDataType::INT32);
  if (!rle) {
    block.putChar(TSDataType::STRING);
    block.putChar(static_cast<char>(0xff)); // SQL NULL
  }
  block.putChar(1); // INT32 group
  block.putInt(42);
  if (!rle) {
    block.putChar(5); // binary group
    block.putString("hello");
  }
  block.putChar(static_cast<char>(0xfe));
  std::vector<int32_t> mapping{0};
  return createSessionDataSet("select v from t", {"v"}, {"VARIANT"}, {{"v", 0}}, 1, 1,
                              std::make_shared<LocalQueryClient>(), 1, {block.str}, true, 0, false,
                              3, "+0000", 1000, mapping);
}

std::unique_ptr<SessionDataSet> variantSingleValue(TSDataType::TSDataType type,
                                                   const std::string& value,
                                                   const std::string& zoneId = "+0800") {
  MyStringBuffer block;
  block.putInt(1);
  block.putChar(TSDataType::VARIANT);
  block.putInt(1);
  block.putChar(static_cast<char>(ColumnEncoding::Int64Array));
  block.putChar(static_cast<char>(ColumnEncoding::Variant));
  block.putBool(false);
  block.putInt64(1);
  block.putChar(type);
  if (type == TSDataType::BOOLEAN) {
    block.putChar(0);
    block.putBool(value == "true");
  } else if (type == TSDataType::TIMESTAMP) {
    block.putChar(2);
    block.putInt64(std::stoll(value));
  } else {
    block.putChar(5);
    block.putString(value);
  }
  block.putChar(static_cast<char>(0xfe));
  std::vector<int32_t> mapping{0};
  return createSessionDataSet("select v from t", {"v"}, {"VARIANT"}, {{"v", 0}}, 1, 1,
                              std::make_shared<LocalQueryClient>(), 1, {block.str}, true, 0, false,
                              1, zoneId, 1000, mapping);
}

// Builds a single binary value column whose declared type (columnTypeList) differs from the
// TsBlock header type, mirroring how the server serializes declared BLOB/OBJECT columns as TEXT.
std::unique_ptr<SessionDataSet> declaredBinaryValue(const std::string& declaredType,
                                                    const std::string& value) {
  MyStringBuffer block;
  block.putInt(1);
  block.putChar(TSDataType::TEXT);
  block.putInt(1);
  block.putChar(static_cast<char>(ColumnEncoding::Int64Array));
  block.putChar(static_cast<char>(ColumnEncoding::BinaryArray));
  block.putBool(false);
  block.putInt64(1);
  block.putBool(false);
  block.putString(value);
  std::vector<int32_t> mapping{0};
  return createSessionDataSet("select v from t", {"v"}, {declaredType}, {{"v", 0}}, 1, 1,
                              std::make_shared<LocalQueryClient>(), 1, {block.str}, true, 0, false,
                              1, "+0000", 1000, mapping);
}
} // namespace

TEST_CASE("Variant values and SQL NULL through both SessionDataSet APIs", "[utils]") {
  auto rows = variantResult(false);
  auto first = rows->next();
  REQUIRE(first->fields.at(0).dataType == TSDataType::INT32);
  REQUIRE(first->fields.at(0).intV.value() == 42);
  auto second = rows->next();
  REQUIRE(second->fields.at(0).stringV.value() == "hello");
  REQUIRE(rows->next()->fields.at(0).isNull());
  REQUIRE_FALSE(rows->next());

  auto data = variantResult(false);
  auto it = data->getIterator();
  REQUIRE(it.next());
  REQUIRE(it.getVariantByIndex(1).value().intV.value() == 42);
  REQUIRE(it.getString("v").value() == "42");
  REQUIRE_THROWS_AS(it.getBooleanByIndex(1), IoTDBException);
  REQUIRE(it.next());
  REQUIRE(it.getVariant("v").value().stringV.value() == "hello");
  REQUIRE(it.getStringByIndex(1).value() == "hello");
  REQUIRE(it.next());
  REQUIRE_FALSE(it.getVariantByIndex(1).has_value());
  REQUIRE_FALSE(it.getVariant("v").has_value());
  REQUIRE_FALSE(it.next());
}

TEST_CASE("Variant accessors repeat the inner RLE value", "[utils]") {
  auto data = variantResult(true);
  auto it = data->getIterator();
  for (int row = 0; row < 3; ++row) {
    REQUIRE(it.next());
    REQUIRE(it.getVariantByIndex(1).value().intV.value() == 42);
    REQUIRE(it.getVariant("v").value().intV.value() == 42);
    REQUIRE(it.getStringByIndex(1).value() == "42");
  }
  REQUIRE_FALSE(it.next());
}

TEST_CASE("Variant display uses runtime type formatting", "[utils]") {
  auto booleanData = variantSingleValue(TSDataType::BOOLEAN, "true");
  auto booleanIterator = booleanData->getIterator();
  REQUIRE(booleanIterator.next());
  REQUIRE(booleanIterator.getString("v").value() == "true");

  auto blobData = variantSingleValue(TSDataType::BLOB, std::string("\x01\x00\xff", 3));
  auto blobIterator = blobData->getIterator();
  REQUIRE(blobIterator.next());
  REQUIRE(blobIterator.getString("v").value() == "0x0100ff");
  auto blobRow = variantSingleValue(TSDataType::BLOB, std::string("\x01\x00\xff", 3))->next();
  REQUIRE(blobRow->toString().find("0x0100ff") != std::string::npos);

  std::string objectDescriptor(8, '\0');
  objectDescriptor[6] = 0x06;
  objectDescriptor[7] = 0x00;
  objectDescriptor += "private/server/path";
  auto objectData = variantSingleValue(TSDataType::OBJECT, objectDescriptor);
  auto objectIterator = objectData->getIterator();
  REQUIRE(objectIterator.next());
  REQUIRE(objectIterator.getString("v").value() == "(Object) 1.50 KB");
  REQUIRE(objectIterator.getVariant("v").value().stringV.value() == "(Object) 1.50 KB");
  auto objectRow = variantSingleValue(TSDataType::OBJECT, objectDescriptor)->next();
  REQUIRE(objectRow->fields.at(0).stringV.value() == "(Object) 1.50 KB");
  REQUIRE(objectRow->toString().find("private/server/path") == std::string::npos);

  auto timestampData = variantSingleValue(TSDataType::TIMESTAMP, "1700000000123");
  auto timestampIterator = timestampData->getIterator();
  REQUIRE(timestampIterator.next());
  REQUIRE(timestampIterator.getString("v").value() == "2023-11-15T06:13:20.123+08:00");
  REQUIRE(timestampIterator.getStringByIndex(1).value() == "2023-11-15T06:13:20.123+08:00");
}

TEST_CASE("Declared BLOB and OBJECT values stay consistent across both SessionDataSet APIs",
          "[utils]") {
  const std::string blob("\x01\x00\xff", 3);
  auto blobData = declaredBinaryValue("BLOB", blob);
  auto blobIterator = blobData->getIterator();
  REQUIRE(blobIterator.next());
  REQUIRE(blobIterator.getString("v").value() == "0x0100ff");
  auto blobRowData = declaredBinaryValue("BLOB", blob);
  auto blobRow = blobRowData->next();
  REQUIRE(blobRow->fields.at(0).stringV.value() == blob);
  REQUIRE(blobRow->toString().find("0x0100ff") != std::string::npos);
  REQUIRE(blobRow->toString().find("0x3078") == std::string::npos);

  std::string objectDescriptor(8, '\0');
  objectDescriptor[6] = 0x06; // big-endian length 1536
  objectDescriptor += "private/server/path";
  auto objectData = declaredBinaryValue("OBJECT", objectDescriptor);
  auto objectIterator = objectData->getIterator();
  REQUIRE(objectIterator.next());
  REQUIRE(objectIterator.getString("v").value() == "(Object) 1.50 KB");
  auto objectRowData = declaredBinaryValue("OBJECT", objectDescriptor);
  auto objectRow = objectRowData->next();
  REQUIRE(objectRow->fields.at(0).stringV.value() == "(Object) 1.50 KB");
  REQUIRE(objectRow->toString().find("private/server/path") == std::string::npos);
}

TEST_CASE("Variant RPC getters track NULL and reject OBJECT binary reads", "[utils]") {
  MyStringBuffer block;
  block.putInt(2);
  block.putChar(TSDataType::VARIANT);
  block.putChar(TSDataType::VARIANT);
  block.putInt(1);
  block.putChar(static_cast<char>(ColumnEncoding::Int64Array));
  block.putChar(static_cast<char>(ColumnEncoding::Variant));
  block.putChar(static_cast<char>(ColumnEncoding::Variant));
  block.putBool(false);
  block.putInt64(1);
  block.putChar(static_cast<char>(0xff)); // NULL
  block.putChar(static_cast<char>(0xfe));
  block.putChar(TSDataType::OBJECT);
  block.putChar(5);
  MyStringBuffer descriptor;
  descriptor.putInt64(1536);
  block.putString(descriptor.str + "private/server/path");
  block.putChar(static_cast<char>(0xfe));

  std::vector<int32_t> mapping{0, 1};
  IoTDBRpcDataSet data("select n, v from t", {"n", "v"}, {"VARIANT", "VARIANT"},
                       {{"n", 0}, {"v", 1}}, true, false, 1, 1,
                       std::make_shared<LocalQueryClient>(), 1, {block.str}, 1, 0, "+0000",
                       "default", 1000, mapping);
  REQUIRE(data.next());
  REQUIRE(data.getVariant("n").isNull());
  REQUIRE(data.isLastReadWasNull());
  REQUIRE(data.getVariantByIndex(2).stringV.value() == "(Object) 1.50 KB");
  REQUIRE_FALSE(data.isLastReadWasNull());
  REQUIRE(data.getVariantByIndex(1).isNull());
  REQUIRE(data.isLastReadWasNull());
  REQUIRE_FALSE(data.getVariant("v").isNull());
  REQUIRE_FALSE(data.isLastReadWasNull());
  REQUIRE_THROWS_AS(data.getBinary("v"), IoTDBException);
  REQUIRE_THROWS_AS(data.getBinaryByIndex(2), IoTDBException);
}

TEST_CASE("Named time zones are rejected with the offset-only hint", "[utils]") {
  try {
    formatDatetime("default", "ms", 1700000000123LL, "Asia/Shanghai");
    FAIL("expected named time zone to be rejected");
  } catch (const IoTDBException& exception) {
    REQUIRE(std::string(exception.what()).find("Only fixed UTC offsets") != std::string::npos);
  }

  auto data = variantSingleValue(TSDataType::TIMESTAMP, "1700000000123", "Asia/Shanghai");
  auto iterator = data->getIterator();
  REQUIRE(iterator.next());
  REQUIRE_THROWS_AS(iterator.getString("v"), IoTDBException);
}

TEST_CASE("Timestamp formatter applies offset, format and precision", "[utils]") {
  constexpr int64_t timestamp = 1700000000123LL;
  const std::string plusColon = "2023-11-15T06:13:20.123+08:00";
  const std::string minusColon = "2023-11-14T17:13:20.123-05:00";
  REQUIRE(formatDatetime("default", "ms", timestamp, "+08:00") == plusColon);
  REQUIRE(formatDatetime("default", "ms", timestamp, "+0800") == plusColon);
  REQUIRE(formatDatetime("default", "ms", timestamp, "-05:00") == minusColon);
  REQUIRE(formatDatetime("default", "ms", timestamp, "-0500") == minusColon);
  REQUIRE(formatDatetime("default", "us", 1700000000123456LL, "+0800") ==
          "2023-11-15T06:13:20.123456+08:00");
  REQUIRE(formatDatetime("long", "ms", timestamp, "+0800") == "1700000000123");

  auto plusData = variantSingleValue(TSDataType::TIMESTAMP, "1700000000123", "+0800");
  auto plusIterator = plusData->getIterator();
  REQUIRE(plusIterator.next());
  REQUIRE(plusIterator.getString("v").value() == plusColon);
  REQUIRE(plusIterator.getStringByIndex(1).value() == plusColon);

  auto minusData = variantSingleValue(TSDataType::TIMESTAMP, "1700000000123", "-0500");
  auto minusIterator = minusData->getIterator();
  REQUIRE(minusIterator.next());
  REQUIRE(minusIterator.getString("v").value() == minusColon);
  REQUIRE(minusIterator.getStringByIndex(1).value() == minusColon);
}

TEST_CASE("Timestamp formatting does not alter the process time zone", "[utils]") {
  const char* previousZone = std::getenv("TZ");
  const bool hadPreviousZone = previousZone != nullptr;
  const std::string savedZone = hadPreviousZone ? previousZone : "";
#ifdef _WIN32
  _putenv_s("TZ", "UTC0");
  _tzset();
#else
  setenv("TZ", "UTC", 1);
  tzset();
#endif

  std::atomic<bool> keepChecking{true};
  std::atomic<bool> sawUnexpectedZone{false};
  std::thread formatter([&keepChecking]() {
    for (int i = 0; i < 5000; ++i) {
      formatDatetime("default", "ms", 1700000000000LL, "+0800");
    }
    keepChecking.store(false);
  });
  std::thread observer([&keepChecking, &sawUnexpectedZone]() {
    while (keepChecking.load()) {
      const std::time_t timestamp = 1700000000;
      std::tm localTime{};
#ifdef _WIN32
      localtime_s(&localTime, &timestamp);
#else
      localtime_r(&timestamp, &localTime);
#endif
      if (localTime.tm_hour != 22) {
        sawUnexpectedZone.store(true);
      }
    }
  });
  formatter.join();
  observer.join();

#ifdef _WIN32
  _putenv_s("TZ", hadPreviousZone ? savedZone.c_str() : "");
  _tzset();
#else
  if (hadPreviousZone) {
    setenv("TZ", savedZone.c_str(), 1);
  } else {
    unsetenv("TZ");
  }
  tzset();
#endif
  REQUIRE_FALSE(sawUnexpectedZone.load());
}

TEST_CASE("VariantColumn getBoolean rejects non-boolean values", "[utils]") {
  Field field(TSDataType::INT32);
  field.intV = 42;
  VariantColumn variant(1, std::vector<TSDataType::TSDataType>{TSDataType::INT32},
                        std::vector<bool>{false}, std::vector<Field>{field});
  REQUIRE_THROWS_AS(variant.getBoolean(0), IoTDBException);
}

TEST_CASE("Variant floating point narrowing follows Java at signed limits", "[utils]") {
  struct Case {
    double value;
    int32_t asInt;
    int64_t asLong;
  };
  const double infinity = std::numeric_limits<double>::infinity();
  const Case cases[] = {{std::numeric_limits<double>::quiet_NaN(), 0, 0},
                        {infinity, INT32_MAX, INT64_MAX},
                        {-infinity, INT32_MIN, INT64_MIN},
                        {std::ldexp(1.0, 31), INT32_MAX, 2147483648LL},
                        {-std::ldexp(1.0, 31), INT32_MIN, INT32_MIN},
                        {std::ldexp(1.0, 63), INT32_MAX, INT64_MAX},
                        {-std::ldexp(1.0, 63), INT32_MIN, INT64_MIN},
                        {1e20, INT32_MAX, INT64_MAX},
                        {-1e20, INT32_MIN, INT64_MIN},
                        {1.75, 1, 1},
                        {-1.75, -1, -1}};
  for (auto type : {TSDataType::FLOAT, TSDataType::DOUBLE}) {
    for (const auto& sample : cases) {
      Field field(type);
      if (type == TSDataType::FLOAT) {
        field.floatV = static_cast<float>(sample.value);
      } else {
        field.doubleV = sample.value;
      }
      VariantColumn column(1, {type}, {false}, {field});
      REQUIRE(column.getInt(0) == sample.asInt);
      REQUIRE(column.getLong(0) == sample.asLong);
    }
  }
}

TEST_CASE("Variant decoder rejects invalid counts and boolean bytes", "[utils]") {
  VariantColumnDecoder decoder;
  MyStringBuffer buffer;
  REQUIRE_THROWS_AS(decoder.readColumn(buffer, TSDataType::VARIANT, -1), IoTDBException);
  buffer.putChar(TSDataType::BOOLEAN);
  buffer.putChar(0);
  buffer.putChar(2);
  buffer.putChar(static_cast<char>(0xfe));
  REQUIRE_THROWS_AS(decoder.readColumn(buffer, TSDataType::VARIANT, 1), IoTDBException);
}
