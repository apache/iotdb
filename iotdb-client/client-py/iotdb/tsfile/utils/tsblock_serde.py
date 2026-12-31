# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

import struct

import numpy as np

from iotdb.utils.Field import VariantValue
from iotdb.utils.IoTDBConstants import TSDataType

# Serialized tsBlock:
#    +-------------+---------------+---------+------------+-----------+----------+
#    | val col cnt | val col types | pos cnt | encodings  | time col  | val col  |
#    +-------------+---------------+---------+------------+-----------+----------+
#    | int32       | list[byte]    | int32   | list[byte] |  bytes    | byte     |
#    +-------------+---------------+---------+------------+-----------+----------+


def deserialize(buffer):
    value_column_count, buffer = read_int_from_buffer(buffer)
    data_types, buffer = read_column_types(buffer, value_column_count)

    position_count, buffer = read_int_from_buffer(buffer)
    column_encodings, buffer = read_column_encoding(buffer, value_column_count + 1)

    time_column_values, _, buffer = read_column(
        column_encodings[0], buffer, 2, position_count
    )
    column_values = []
    null_indicators = []
    for i in range(value_column_count):
        column_value, null_indicator, buffer = read_column(
            column_encodings[i + 1], buffer, data_types[i], position_count
        )
        column_values.append(column_value)
        null_indicators.append(null_indicator)

    return time_column_values, column_values, null_indicators, position_count


# General Methods


def read_int_from_buffer(buffer):
    raw, buffer = read_from_buffer(buffer, 4)
    return struct.unpack(">i", raw)[0], buffer


def read_byte_from_buffer(buffer):
    return read_from_buffer(buffer, 1)


def read_from_buffer(buffer, size):
    if size < 0 or len(buffer) < size:
        raise Exception(
            "Truncated tsBlock value: expected {} bytes, got {}".format(
                size, len(buffer)
            )
        )
    res = buffer[:size]
    new_buffer = buffer[size:]
    return res, new_buffer


# Read ColumnType


def read_column_types(buffer, value_column_count):
    raw, new_buffer = read_from_buffer(buffer, value_column_count)
    data_types = np.frombuffer(raw, dtype=np.uint8)
    if not np.all(np.isin(data_types, (0, 1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 13))):
        raise Exception("Invalid data type encountered: " + str(data_types))
    return data_types, new_buffer


# Read ColumnEncodings


def read_column_encoding(buffer, size):
    raw, new_buffer = read_from_buffer(buffer, size)
    return np.frombuffer(raw, dtype=np.uint8), new_buffer


# Read Column


def deserialize_null_indicators(buffer, size):
    marker, buffer = read_from_buffer(buffer, 1)
    may_have_null = marker[0]
    if may_have_null != 0:
        return deserialize_from_boolean_array(buffer, size)
    return None, buffer


# Serialized data layout:
#    +---------------+-----------------+-------------+
#    | may have null | null indicators |   values    |
#    +---------------+-----------------+-------------+
#    | byte          | list[byte]      | list[int64] |
#    +---------------+-----------------+-------------+


def read_int64_column(buffer, data_type, position_count):
    null_indicators, buffer = deserialize_null_indicators(buffer, position_count)
    if null_indicators is None:
        size = position_count
    else:
        size = np.count_nonzero(~null_indicators)

    if data_type == 2:
        dtype = ">i8"
    elif data_type == 4:
        dtype = ">f8"
    else:
        raise Exception("Invalid data type: " + str(data_type))
    values = np.frombuffer(buffer, dtype, count=size)
    buffer = buffer[size * 8 :]
    return values, null_indicators, buffer


# Serialized data layout:
#    +---------------+-----------------+-------------+
#    | may have null | null indicators |   values    |
#    +---------------+-----------------+-------------+
#    | byte          | list[byte]      | list[int32] |
#    +---------------+-----------------+-------------+


def read_int32_column(buffer, data_type, position_count):
    null_indicators, buffer = deserialize_null_indicators(buffer, position_count)
    if null_indicators is None:
        size = position_count
    else:
        size = np.count_nonzero(~null_indicators)

    if (data_type == 1) or (data_type == 9):
        dtype = ">i4"
    elif data_type == 3:
        dtype = ">f4"
    else:
        raise Exception("Invalid data type: " + str(data_type))
    values = np.frombuffer(buffer, dtype, count=size)
    buffer = buffer[size * 4 :]
    return values, null_indicators, buffer


# Serialized data layout:
#    +---------------+-----------------+-------------+
#    | may have null | null indicators |   values    |
#    +---------------+-----------------+-------------+
#    | byte          | list[byte]      | list[byte] |
#    +---------------+-----------------+-------------+


def read_byte_column(buffer, data_type, position_count):
    if data_type != 0:
        raise Exception("Invalid data type: " + str(data_type))
    null_indicators, buffer = deserialize_null_indicators(buffer, position_count)
    res, buffer = deserialize_from_boolean_array(buffer, position_count)
    return res, null_indicators, buffer


def deserialize_from_boolean_array(buffer, size):
    num_bytes = (size + 7) // 8
    packed_boolean_array, buffer = read_from_buffer(buffer, num_bytes)
    arr = np.frombuffer(packed_boolean_array, dtype=np.uint8)
    output = np.unpackbits(arr)[:size].astype(bool)
    return output, buffer


# Serialized data layout:
#    +---------------+-----------------+-------------+
#    | may have null | null indicators |   values    |
#    +---------------+-----------------+-------------+
#    | byte          | list[byte]      | list[entry] |
#    +---------------+-----------------+-------------+
#
# Each entry is represented as:
#    +---------------+-------+
#    | value length  | value |
#    +---------------+-------+
#    | int32         | bytes |
#    +---------------+-------+


def read_binary_column(buffer, data_type, position_count):
    if data_type not in (5, 10, 11, 12):
        raise Exception("Invalid data type: " + str(data_type))
    null_indicators, buffer = deserialize_null_indicators(buffer, position_count)

    if null_indicators is None:
        size = position_count
    else:
        size = np.count_nonzero(~null_indicators)
    values = np.empty(size, dtype=object)
    for i in range(size):
        length, buffer = read_int_from_buffer(buffer)
        res, buffer = read_from_buffer(buffer, int(length))
        values[i] = res.tobytes()
    return values, null_indicators, buffer


def read_variant_column(buffer, data_type, position_count):
    if data_type != TSDataType.VARIANT:
        raise Exception("Invalid data type: " + str(data_type))

    null_marker = 0xFF
    end_marker = 0xFE
    type_codes, buffer = read_from_buffer(buffer, position_count)
    type_codes = np.frombuffer(type_codes, dtype=np.uint8).tolist()
    values = [None] * position_count
    row_types = [None] * position_count
    group_rows = {group: [] for group in range(6)}
    group_for_type = {
        0: 0,
        1: 1,
        9: 1,
        2: 2,
        8: 2,
        3: 3,
        4: 4,
        5: 5,
        10: 5,
        11: 5,
        12: 5,
    }
    for row, code in enumerate(type_codes):
        if code == null_marker:
            continue
        if code not in group_for_type:
            raise Exception("Invalid VARIANT row type: " + str(code))
        row_types[row] = TSDataType(code)
        group_rows[group_for_type[code]].append(row)

    seen_groups = set()
    end_seen = False
    while len(buffer) > 0:
        group_code, buffer = read_byte_from_buffer(buffer)
        group = int(group_code[0])
        if group == end_marker:
            end_seen = True
            break
        if group >= 0x80 or group >= 6 or group in seen_groups:
            raise Exception("Invalid VARIANT value group: " + str(group))
        if not group_rows[group]:
            raise Exception("Unexpected VARIANT value group: " + str(group))
        seen_groups.add(group)
        for row in group_rows[group]:
            code = type_codes[row]
            if group == 0:
                raw, buffer = read_from_buffer(buffer, 1)
                if raw[0] not in (0, 1):
                    raise Exception("Invalid VARIANT boolean value: " + str(raw[0]))
                value = bool(raw[0])
            elif group == 1:
                raw, buffer = read_from_buffer(buffer, 4)
                value = struct.unpack(">i", raw)[0]
            elif group == 2:
                raw, buffer = read_from_buffer(buffer, 8)
                value = struct.unpack(">q", raw)[0]
            elif group == 3:
                raw, buffer = read_from_buffer(buffer, 4)
                value = struct.unpack(">f", raw)[0]
            elif group == 4:
                raw, buffer = read_from_buffer(buffer, 8)
                value = struct.unpack(">d", raw)[0]
            else:
                length, buffer = read_int_from_buffer(buffer)
                raw, buffer = read_from_buffer(buffer, int(length))
                value = raw.tobytes()
            values[row] = VariantValue(row_types[row], value)
    if not end_seen:
        raise Exception("Missing VARIANT end marker")

    expected_groups = {group for group, rows in group_rows.items() if rows}
    if expected_groups != seen_groups:
        raise Exception("Missing VARIANT value group")
    return (
        np.array(values, dtype=object),
        np.array([code == null_marker for code in type_codes], dtype=bool),
        buffer,
    )


# Serialized data layout:
#    +-----------+-------------------------+
#    | encoding  | serialized inner column |
#    +-----------+-------------------------+
#    | byte      | list[byte]              |
#    +-----------+-------------------------+


def read_run_length_column(buffer, data_type, position_count):
    encoding, buffer = read_byte_from_buffer(buffer)
    column, null_indicators, buffer = read_column(encoding[0], buffer, data_type, 1)
    return (
        repeat(column, data_type, position_count),
        (
            None
            if null_indicators is None
            else np.full(position_count, null_indicators[0])
        ),
        buffer,
    )


def repeat(column, data_type, position_count):
    if data_type in (0, 5):
        if column.size == 1:
            return np.full(
                position_count, column[0], dtype=(bool if data_type == 0 else object)
            )
        else:
            return np.array(column * position_count, dtype=object)
    else:
        return column.repeat(position_count)


def read_dictionary_column(buffer, data_type, position_count):
    raise Exception("dictionary column not implemented")


ENCODING_FUNC_MAP = {
    0: read_byte_column,
    1: read_int32_column,
    2: read_int64_column,
    3: read_binary_column,
    4: read_run_length_column,
    5: read_dictionary_column,
    6: read_variant_column,
}


def read_column(encoding, buffer, data_type, position_count):
    try:
        func = ENCODING_FUNC_MAP[encoding]
    except KeyError:
        raise Exception("Unsupported encoding: " + str(encoding))
    return func(buffer, data_type, position_count)
