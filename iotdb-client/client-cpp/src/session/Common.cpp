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

#include "Common.h"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <iterator>
#include <sstream>
#include <typeinfo>
#include <vector>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#endif

LogLevelType LOG_LEVEL = LEVEL_WARN;

namespace {

struct ZoneTime {
  std::tm localTime{};
  int32_t offsetSeconds = 0;
};

bool parseFixedOffset(const std::string& zoneId, int32_t& offsetSeconds) {
  if (zoneId.size() != 5 && zoneId.size() != 6) {
    return false;
  }
  if ((zoneId[0] != '+' && zoneId[0] != '-') || (zoneId.size() == 6 && zoneId[3] != ':')) {
    return false;
  }
  const size_t minuteStart = zoneId.size() == 6 ? 4 : 3;
  const std::string hourText = zoneId.substr(1, 2);
  const std::string minuteText = zoneId.substr(minuteStart, 2);
  if (!std::all_of(hourText.begin(), hourText.end(),
                   [](unsigned char c) { return std::isdigit(c); }) ||
      !std::all_of(minuteText.begin(), minuteText.end(),
                   [](unsigned char c) { return std::isdigit(c); })) {
    return false;
  }
  const int hours = std::stoi(hourText);
  const int minutes = std::stoi(minuteText);
  if (hours > 23 || minutes > 59) {
    return false;
  }
  const int sign = zoneId[0] == '-' ? -1 : 1;
  offsetSeconds = sign * (hours * 3600 + minutes * 60);
  return true;
}

uint32_t readBigEndianUint32(const std::vector<unsigned char>& bytes, size_t offset) {
  return (static_cast<uint32_t>(bytes.at(offset)) << 24) |
         (static_cast<uint32_t>(bytes.at(offset + 1)) << 16) |
         (static_cast<uint32_t>(bytes.at(offset + 2)) << 8) |
         static_cast<uint32_t>(bytes.at(offset + 3));
}

uint64_t readBigEndianUint64(const std::vector<unsigned char>& bytes, size_t offset) {
  uint64_t value = 0;
  for (size_t i = 0; i < 8; ++i) {
    value = (value << 8) | bytes.at(offset + i);
  }
  return value;
}

int64_t readSignedBigEndian(const std::vector<unsigned char>& bytes, size_t offset, size_t size) {
  uint64_t value = 0;
  for (size_t i = 0; i < size; ++i) {
    value = (value << 8) | bytes.at(offset + i);
  }
  if (size < 8 && (value & (uint64_t{1} << (size * 8 - 1)))) {
    value |= (~uint64_t{0}) << (size * 8);
  }
  return static_cast<int64_t>(value);
}

struct TzifCounts {
  uint32_t gmtCount;
  uint32_t standardCount;
  uint32_t leapCount;
  uint32_t transitionCount;
  uint32_t typeCount;
  uint32_t abbreviationCount;
};

TzifCounts readTzifCounts(const std::vector<unsigned char>& bytes, size_t headerOffset) {
  if (headerOffset + 44 > bytes.size() || bytes[headerOffset] != 'T' ||
      bytes[headerOffset + 1] != 'Z' || bytes[headerOffset + 2] != 'i' ||
      bytes[headerOffset + 3] != 'f') {
    throw IoTDBException("Invalid time zone database file");
  }
  return {
      readBigEndianUint32(bytes, headerOffset + 20), readBigEndianUint32(bytes, headerOffset + 24),
      readBigEndianUint32(bytes, headerOffset + 28), readBigEndianUint32(bytes, headerOffset + 32),
      readBigEndianUint32(bytes, headerOffset + 36), readBigEndianUint32(bytes, headerOffset + 40)};
}

size_t getTzifBlockSize(const TzifCounts& counts, size_t transitionTimeSize) {
  return static_cast<size_t>(counts.transitionCount) * (transitionTimeSize + 1) +
         static_cast<size_t>(counts.typeCount) * 6 + counts.abbreviationCount +
         static_cast<size_t>(counts.leapCount) * (transitionTimeSize + 4) + counts.standardCount +
         counts.gmtCount;
}

int32_t getTzifOffset(const std::vector<unsigned char>& bytes, int64_t timestamp) {
  size_t headerOffset = 0;
  size_t transitionTimeSize = 4;
  TzifCounts counts = readTzifCounts(bytes, headerOffset);
  const unsigned char version = bytes[4];
  if (version == '2' || version == '3' || version == '4') {
    headerOffset += 44 + getTzifBlockSize(counts, 4);
    counts = readTzifCounts(bytes, headerOffset);
    transitionTimeSize = 8;
  }

  const size_t dataOffset = headerOffset + 44;
  const size_t transitionsOffset = dataOffset;
  const size_t indexesOffset =
      transitionsOffset + static_cast<size_t>(counts.transitionCount) * transitionTimeSize;
  const size_t typesOffset = indexesOffset + counts.transitionCount;
  if (counts.typeCount == 0 ||
      typesOffset + static_cast<size_t>(counts.typeCount) * 6 > bytes.size()) {
    throw IoTDBException("Invalid time zone database transition table");
  }

  uint8_t typeIndex = 0;
  bool foundTransition = false;
  for (uint32_t i = 0; i < counts.transitionCount; ++i) {
    const int64_t transition =
        transitionTimeSize == 8
            ? static_cast<int64_t>(readBigEndianUint64(bytes, transitionsOffset + i * 8))
            : readSignedBigEndian(bytes, transitionsOffset + i * 4, 4);
    if (transition > timestamp) {
      break;
    }
    typeIndex = bytes.at(indexesOffset + i);
    foundTransition = true;
  }

  if (!foundTransition) {
    for (uint32_t i = 0; i < counts.typeCount; ++i) {
      if (bytes.at(typesOffset + i * 6 + 4) == 0) {
        typeIndex = static_cast<uint8_t>(i);
        break;
      }
    }
  }
  if (typeIndex >= counts.typeCount) {
    throw IoTDBException("Invalid time zone database type index");
  }
  return static_cast<int32_t>(readSignedBigEndian(bytes, typesOffset + typeIndex * 6, 4));
}

int32_t getNamedZoneOffset(const std::string& zoneId, int64_t timestamp) {
#ifdef _WIN32
  static const std::map<std::string, std::wstring> windowsZoneIds = {
      {"UTC", L"UTC"},
      {"Etc/UTC", L"UTC"},
      {"GMT", L"UTC"},
      {"Asia/Shanghai", L"China Standard Time"},
      {"Asia/Tokyo", L"Tokyo Standard Time"},
      {"America/New_York", L"Eastern Standard Time"},
      {"America/Chicago", L"Central Standard Time"},
      {"America/Denver", L"Mountain Standard Time"},
      {"America/Los_Angeles", L"Pacific Standard Time"},
      {"Europe/London", L"GMT Standard Time"},
      {"Europe/Paris", L"Romance Standard Time"},
      {"Europe/Berlin", L"W. Europe Standard Time"},
      {"Australia/Sydney", L"AUS Eastern Standard Time"}};
  const auto windowsZoneId = windowsZoneIds.find(zoneId);
  if (windowsZoneId == windowsZoneIds.end()) {
    throw IoTDBException("Unsupported named time zone on Windows: " + zoneId);
  }

  DYNAMIC_TIME_ZONE_INFORMATION dynamicZone{};
  bool foundZone = false;
  for (DWORD index = 0; EnumDynamicTimeZoneInformation(index, &dynamicZone) == ERROR_SUCCESS;
       ++index) {
    if (windowsZoneId->second == dynamicZone.TimeZoneKeyName) {
      foundZone = true;
      break;
    }
  }
  if (!foundZone) {
    throw IoTDBException("Unable to find Windows time zone for: " + zoneId);
  }

  const std::time_t utcTimestamp = static_cast<std::time_t>(timestamp);
  std::tm utcTime{};
  if (gmtime_s(&utcTime, &utcTimestamp) != 0) {
    throw IoTDBException("Timestamp is outside the supported time range");
  }
  SYSTEMTIME utcSystemTime{};
  utcSystemTime.wYear = static_cast<WORD>(utcTime.tm_year + 1900);
  utcSystemTime.wMonth = static_cast<WORD>(utcTime.tm_mon + 1);
  utcSystemTime.wDay = static_cast<WORD>(utcTime.tm_mday);
  utcSystemTime.wDayOfWeek = static_cast<WORD>(utcTime.tm_wday);
  utcSystemTime.wHour = static_cast<WORD>(utcTime.tm_hour);
  utcSystemTime.wMinute = static_cast<WORD>(utcTime.tm_min);
  utcSystemTime.wSecond = static_cast<WORD>(utcTime.tm_sec);

  SYSTEMTIME localSystemTime{};
  if (!SystemTimeToTzSpecificLocalTimeEx(&dynamicZone, &utcSystemTime, &localSystemTime)) {
    throw IoTDBException("Unable to convert timestamp to Windows time zone: " + zoneId);
  }
  std::tm localTime{};
  localTime.tm_year = static_cast<int>(localSystemTime.wYear) - 1900;
  localTime.tm_mon = static_cast<int>(localSystemTime.wMonth) - 1;
  localTime.tm_mday = static_cast<int>(localSystemTime.wDay);
  localTime.tm_hour = static_cast<int>(localSystemTime.wHour);
  localTime.tm_min = static_cast<int>(localSystemTime.wMinute);
  localTime.tm_sec = static_cast<int>(localSystemTime.wSecond);
  const std::time_t localAsUtc = _mkgmtime(&localTime);
  return static_cast<int32_t>(std::difftime(localAsUtc, utcTimestamp));
#else
  if (zoneId.empty() || zoneId.find("..") != std::string::npos || zoneId.front() == '/' ||
      zoneId.find('\\') != std::string::npos) {
    throw IoTDBException("Invalid named time zone: " + zoneId);
  }
  std::vector<unsigned char> bytes;
  for (const std::string& root : {"/usr/share/zoneinfo/", "/var/db/timezone/zoneinfo/"}) {
    std::ifstream file(root + zoneId, std::ios::binary);
    if (!file) {
      continue;
    }
    bytes.assign(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
    break;
  }
  if (bytes.empty()) {
    throw IoTDBException("Unable to load named time zone: " + zoneId);
  }
  return getTzifOffset(bytes, timestamp);
#endif
}

ZoneTime convertToZoneTime(int64_t timestamp, const std::string& zoneId) {
  int32_t offsetSeconds = 0;
  if (!parseFixedOffset(zoneId, offsetSeconds)) {
    offsetSeconds = getNamedZoneOffset(zoneId, timestamp);
  }
  const std::time_t localTimestamp = static_cast<std::time_t>(timestamp + offsetSeconds);
  ZoneTime result;
#ifdef _WIN32
  if (gmtime_s(&result.localTime, &localTimestamp) != 0) {
    throw IoTDBException("Timestamp is outside the supported time range");
  }
#else
  if (gmtime_r(&localTimestamp, &result.localTime) == nullptr) {
    throw IoTDBException("Timestamp is outside the supported time range");
  }
#endif
  result.offsetSeconds = offsetSeconds;
  return result;
}

std::string formatUtcOffset(int32_t offsetSeconds) {
  const char sign = offsetSeconds < 0 ? '-' : '+';
  const int64_t absoluteOffset =
      offsetSeconds < 0 ? -static_cast<int64_t>(offsetSeconds) : offsetSeconds;
  std::ostringstream offset;
  offset << sign << std::setw(2) << std::setfill('0') << absoluteOffset / 3600 << ":"
         << std::setw(2) << std::setfill('0') << (absoluteOffset % 3600) / 60;
  return offset.str();
}

} // namespace

std::string extractExceptionMessage(const std::exception& exception) {
  const char* what = exception.what();
  if (what != nullptr) {
    std::string message(what);
    if (!message.empty() && message != "std::exception") {
      return message;
    }
  }
  return std::string("Unhandled exception type: ") + typeid(exception).name();
}

std::string extractExceptionMessage(const std::exception_ptr& exceptionPtr) {
  if (exceptionPtr == nullptr) {
    return "Unknown exception";
  }
  try {
    std::rethrow_exception(exceptionPtr);
  } catch (const std::exception& exception) {
    return extractExceptionMessage(exception);
  } catch (...) {
    return "Unknown non-std exception";
  }
}

std::string getTimePrecision(int32_t timeFactor) {
  if (timeFactor >= 1000000)
    return "us";
  if (timeFactor >= 1000)
    return "ms";
  return "s";
}

std::string formatDatetime(const std::string& format, const std::string& precision,
                           int64_t timestamp, const std::string& zoneId) {
  if (format == "long" || format == "number") {
    return std::to_string(timestamp);
  }
  const int64_t factor = precision == "us" ? 1000000 : precision == "ns" ? 1000000000 : 1000;
  int64_t seconds = timestamp / factor;
  int64_t fraction = timestamp % factor;
  if (fraction < 0) {
    --seconds;
    fraction += factor;
  }

  const ZoneTime zoneTime = convertToZoneTime(seconds, zoneId.empty() ? "UTC" : zoneId);
  char buffer[128] = {};
  std::string result;
  if (format == "default" || format == "iso8601") {
    std::strftime(buffer, sizeof(buffer), "%Y-%m-%dT%H:%M:%S", &zoneTime.localTime);
    std::ostringstream formatted;
    formatted << buffer << "."
              << std::setw(precision == "us"   ? 6
                           : precision == "ns" ? 9
                                               : 3)
              << std::setfill('0') << fraction;
    formatted << formatUtcOffset(zoneTime.offsetSeconds);
    result = formatted.str();
  } else {
    std::strftime(buffer, sizeof(buffer), format.c_str(), &zoneTime.localTime);
    result = buffer;
  }

  return result;
}

std::string formatBlobValue(const std::string& value) {
  static const char* hex = "0123456789abcdef";
  std::string result = "0x";
  result.reserve(2 + value.size() * 2);
  for (unsigned char byte : value) {
    result.push_back(hex[byte >> 4]);
    result.push_back(hex[byte & 0x0f]);
  }
  return result;
}

std::string formatObjectValue(const std::string& value) {
  if (value.size() < sizeof(int64_t)) {
    throw IoTDBException("OBJECT value is missing its length descriptor");
  }
  uint64_t length = 0;
  for (size_t i = 0; i < sizeof(int64_t); ++i) {
    length = (length << 8) | static_cast<unsigned char>(value[i]);
  }
  std::ostringstream formatted;
  formatted << "(Object) ";
  if (length < 1024) {
    formatted << length << " B";
  } else if (length < 1024 * 1024) {
    formatted << std::fixed << std::setprecision(2) << length / 1024.0 << " KB";
  } else if (length < 1024ULL * 1024 * 1024) {
    formatted << std::fixed << std::setprecision(2) << length / (1024.0 * 1024) << " MB";
  } else {
    formatted << std::fixed << std::setprecision(2) << length / (1024.0 * 1024 * 1024) << " GB";
  }
  return formatted.str();
}

std::tm convertToTimestamp(int64_t value, int32_t timeFactor) {
  std::time_t time = static_cast<std::time_t>(value / timeFactor);
  return *std::localtime(&time);
}

TSDataType::TSDataType getDataTypeByStr(const std::string& typeStr) {
  if (typeStr == "BOOLEAN")
    return TSDataType::BOOLEAN;
  if (typeStr == "INT32")
    return TSDataType::INT32;
  if (typeStr == "INT64")
    return TSDataType::INT64;
  if (typeStr == "FLOAT")
    return TSDataType::FLOAT;
  if (typeStr == "DOUBLE")
    return TSDataType::DOUBLE;
  if (typeStr == "TEXT")
    return TSDataType::TEXT;
  if (typeStr == "TIMESTAMP")
    return TSDataType::TIMESTAMP;
  if (typeStr == "DATE")
    return TSDataType::DATE;
  if (typeStr == "BLOB")
    return TSDataType::BLOB;
  if (typeStr == "STRING")
    return TSDataType::STRING;
  if (typeStr == "OBJECT")
    return TSDataType::OBJECT;
  if (typeStr == "VARIANT")
    return TSDataType::VARIANT;
  return TSDataType::UNKNOWN;
}

std::tm int32ToDate(int32_t value) {
  std::time_t time = static_cast<std::time_t>(value) * 86400;
  return *std::localtime(&time);
}

MyStringBuffer::MyStringBuffer() : pos(0) {
  checkBigEndian();
}

MyStringBuffer::MyStringBuffer(const std::string& str) : str(str), pos(0) {
  checkBigEndian();
}

void MyStringBuffer::reserve(size_t n) {
  str.reserve(n);
}

void MyStringBuffer::clear() {
  str.clear();
  pos = 0;
}

bool MyStringBuffer::hasRemaining() {
  return pos < str.size();
}

int MyStringBuffer::getInt() {
  return *(int*)getOrderedByte(4);
}

IoTDBDate MyStringBuffer::getDate() {
  return parseIntToDate(getInt());
}

int64_t MyStringBuffer::getInt64() {
#ifdef ARCH32
  const char* buf_addr = getOrderedByte(8);
  if (reinterpret_cast<uint32_t>(buf_addr) % 4 == 0) {
    return *(int64_t*)buf_addr;
  } else {
    char tmp_buf[8];
    memcpy(tmp_buf, buf_addr, 8);
    return *(int64_t*)tmp_buf;
  }
#else
  return *(int64_t*)getOrderedByte(8);
#endif
}

float MyStringBuffer::getFloat() {
  return *(float*)getOrderedByte(4);
}

double MyStringBuffer::getDouble() {
#ifdef ARCH32
  const char* buf_addr = getOrderedByte(8);
  if (reinterpret_cast<uint32_t>(buf_addr) % 4 == 0) {
    return *(double*)buf_addr;
  } else {
    char tmp_buf[8];
    memcpy(tmp_buf, buf_addr, 8);
    return *(double*)tmp_buf;
  }
#else
  return *(double*)getOrderedByte(8);
#endif
}

char MyStringBuffer::getChar() {
  if (pos >= str.size()) {
    throw IoTDBException("MyStringBuffer::getChar: read past end (pos=" + std::to_string(pos) +
                         ", size=" + std::to_string(str.size()) + ")");
  }
  return str[pos++];
}

bool MyStringBuffer::getBool() {
  char value = getChar();
  if (value != 0 && value != 1) {
    throw IoTDBException("MyStringBuffer::getBool: invalid boolean value");
  }
  return value == 1;
}

std::string MyStringBuffer::getString() {
  const int lenInt = getInt();
  if (lenInt < 0) {
    throw IoTDBException("MyStringBuffer::getString: negative length");
  }
  const size_t len = static_cast<size_t>(lenInt);
  if (pos > str.size() || len > str.size() - pos) {
    throw IoTDBException(
        "MyStringBuffer::getString: length exceeds buffer (pos=" + std::to_string(pos) +
        ", len=" + std::to_string(len) + ", size=" + std::to_string(str.size()) + ")");
  }
  const size_t tmpPos = pos;
  pos += len;
  return str.substr(tmpPos, len);
}

void MyStringBuffer::putInt(int ins) {
  putOrderedByte((char*)&ins, 4);
}

void MyStringBuffer::putDate(IoTDBDate date) {
  putInt(parseDateExpressionToInt(date));
}

void MyStringBuffer::putInt64(int64_t ins) {
  putOrderedByte((char*)&ins, 8);
}

void MyStringBuffer::putFloat(float ins) {
  putOrderedByte((char*)&ins, 4);
}

void MyStringBuffer::putDouble(double ins) {
  putOrderedByte((char*)&ins, 8);
}

void MyStringBuffer::putChar(char ins) {
  str += ins;
}

void MyStringBuffer::putBool(bool ins) {
  char tmp = ins ? 1 : 0;
  str += tmp;
}

void MyStringBuffer::putString(const std::string& ins) {
  putInt((int)(ins.size()));
  str += ins;
}

void MyStringBuffer::concat(const std::string& ins) {
  str.append(ins);
}

void MyStringBuffer::checkBigEndian() {
  static int chk = 0x0201;
  isBigEndian = (0x01 != *(char*)(&chk));
}

const char* MyStringBuffer::getOrderedByte(size_t len) {
  if (pos > str.size() || len > str.size() - pos) {
    throw IoTDBException(
        "MyStringBuffer::getOrderedByte: read past end (pos=" + std::to_string(pos) +
        ", len=" + std::to_string(len) + ", size=" + std::to_string(str.size()) + ")");
  }
  const char* p = nullptr;
  if (isBigEndian) {
    p = str.c_str() + pos;
  } else {
    const char* tmp = str.c_str();
    for (size_t i = pos; i < pos + len; i++) {
      numericBuf[pos + len - 1 - i] = tmp[i];
    }
    p = numericBuf;
  }
  pos += len;
  return p;
}

void MyStringBuffer::putOrderedByte(char* buf, int len) {
  if (isBigEndian) {
    str.append(buf, len);
  } else {
    for (int i = len - 1; i > -1; i--) {
      str += buf[i];
    }
  }
}

BitMap::BitMap(size_t size) {
  resize(size);
}

void BitMap::resize(size_t size) {
  this->size = size;
  this->bits.resize((size >> 3) + 1);
  reset();
}

bool BitMap::mark(size_t position) {
  if (position >= size)
    return false;

  bits[position >> 3] |= (char)1 << (position % 8);
  return true;
}

bool BitMap::unmark(size_t position) {
  if (position >= size)
    return false;

  bits[position >> 3] &= ~((char)1 << (position % 8));
  return true;
}

void BitMap::markAll() {
  std::fill(bits.begin(), bits.end(), (char)0XFF);
}

void BitMap::reset() {
  std::fill(bits.begin(), bits.end(), (char)0);
}

bool BitMap::isMarked(size_t position) const {
  if (position >= size)
    return false;

  return (bits[position >> 3] & ((char)1 << (position % 8))) != 0;
}

bool BitMap::isAllUnmarked() const {
  size_t j;
  for (j = 0; j < size >> 3; j++) {
    if (bits[j] != (char)0) {
      return false;
    }
  }
  for (j = 0; j < size % 8; j++) {
    if ((bits[size >> 3] & ((char)1 << j)) != 0) {
      return false;
    }
  }
  return true;
}

bool BitMap::isAllMarked() const {
  return isRangeAllMarked(0, size);
}

bool BitMap::isRangeAllMarked(size_t start, size_t length) const {
  // size_t addition can wrap; short-circuit so `size - start` is only used when
  // start <= size. Out-of-range matches mark()/isMarked(): return false.
  if (start > size || length > size - start) {
    return false;
  }
  if (length == 0) {
    return true;
  }

  const size_t end = start + length;
  const size_t firstByte = start >> 3;
  const size_t lastByte = (end - 1) >> 3;
  if (firstByte == lastByte) {
    const unsigned char mask = static_cast<unsigned char>(((1U << length) - 1U) << (start & 7U));
    return (static_cast<unsigned char>(bits[firstByte]) & mask) == mask;
  }

  const unsigned char firstMask = static_cast<unsigned char>((0xFFU << (start & 7U)) & 0xFFU);
  if ((static_cast<unsigned char>(bits[firstByte]) & firstMask) != firstMask) {
    return false;
  }
  for (size_t index = firstByte + 1; index < lastByte; index++) {
    if (static_cast<unsigned char>(bits[index]) != 0xFFU) {
      return false;
    }
  }
  const size_t lastBitCount = end & 7U;
  const unsigned char lastMask =
      lastBitCount == 0 ? 0xFFU : static_cast<unsigned char>((1U << lastBitCount) - 1U);
  return (static_cast<unsigned char>(bits[lastByte]) & lastMask) == lastMask;
}

const std::vector<char>& BitMap::getByteArray() const {
  return this->bits;
}

size_t BitMap::getSize() const {
  return this->size;
}
