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
import pytest

from iotdb.tsfile.utils.tsblock_serde import read_variant_column
from iotdb.utils.Field import Field, VariantValue
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.SessionDataSet import SessionDataSet, get_typed_point


def _variant_payload():
    type_codes = bytes(
        [
            TSDataType.BOOLEAN,
            TSDataType.INT32,
            TSDataType.DATE,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
            TSDataType.TEXT,
            TSDataType.BLOB,
            TSDataType.OBJECT,
            0xFF,
        ]
    )
    payload = bytearray(type_codes)
    payload.extend([0, 1, 1])
    payload.extend(struct.pack(">ii", 42, 20260101))
    payload.extend([2])
    payload.extend(struct.pack(">qq", 7, 1700000000123))
    payload.extend([3])
    payload.extend(struct.pack(">f", 1.25))
    payload.extend([4])
    payload.extend(struct.pack(">d", 2.5))
    payload.extend([5])
    for value in (b"text", b"\x00\x01", b"object"):
        payload.extend(struct.pack(">i", len(value)))
        payload.extend(value)
    payload.append(0xFE)
    return bytes(payload)


def _variant_block():
    header = struct.pack(">iBiBB", 1, TSDataType.VARIANT, 3, 2, 6)
    times = struct.pack(">?qqq", False, 1, 2, 3)
    values = bytes([TSDataType.INT32, TSDataType.TEXT, 0xFF])
    values += bytes([1]) + struct.pack(">i", 42)
    values += bytes([5, 0, 0, 0, 4]) + b"text" + bytes([0xFE])
    return header + times + values


@pytest.mark.parametrize(
    "size, expected",
    [
        (42, "42 B"),
        (1024, "1.00 KB"),
        (1152, "1.13 KB"),
        (1536, "1.50 KB"),
        (2**20, "1.00 MB"),
        (2**30, "1.00 GB"),
        (2**40, "1024.00 GB"),
    ],
)
def test_object_summary_and_copy(size, expected):
    descriptor = struct.pack(">q", size) + b"example/path"
    wrapped = Field(TSDataType.VARIANT, VariantValue(TSDataType.OBJECT, descriptor))
    expected = "(Object) " + expected
    assert Field.copy(wrapped).get_variant_value() == expected
    for field in (Field(TSDataType.OBJECT, descriptor), wrapped.get_variant()):
        assert field.get_binary_value() is None
        assert field.get_string_value() == expected
        assert get_typed_point(field) == expected
        assert Field.copy(field).get_object_value(TSDataType.OBJECT) == expected


@pytest.mark.parametrize("declared", [TSDataType.OBJECT, TSDataType.VARIANT])
def test_typed_null_returns_none_sentinel(declared):
    null_object = Field(declared, None)
    assert null_object.is_null()
    assert get_typed_point(null_object) is None
    assert get_typed_point(null_object, "NULL") == "NULL"


@pytest.mark.parametrize("declared", [TSDataType.OBJECT, TSDataType.VARIANT])
@pytest.mark.parametrize("method", ["next_df", "todf"])
def test_object_dataframe(declared, method):
    descriptor = struct.pack(">q", 1536) + b"example/path"
    value = struct.pack(">i", len(descriptor)) + descriptor
    if declared == TSDataType.OBJECT:
        encoding = 3
        payload = bytes([1, 0x40]) + value
    else:
        encoding = 6
        payload = bytes([TSDataType.OBJECT, 0xFF, 5]) + value + bytes([0xFE])
    block = struct.pack(">iBiBB?qq", 1, declared, 2, 2, encoding, False, 1, 2) + payload
    result = SessionDataSet(
        sql="select v from t",
        column_name_list=["v"],
        column_type_list=[declared.name],
        column_name_index={"v": 0},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[block],
        ignore_timestamp=False,
        time_out=0,
        more_data=False,
        fetch_size=2,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0],
    )
    assert getattr(result, method)()["v"].tolist() == ["(Object) 1.50 KB", None]


def test_read_variant_column_decodes_all_groups_and_nulls():
    values, nulls, remaining = read_variant_column(
        memoryview(_variant_payload()), TSDataType.VARIANT, 11
    )

    assert remaining == b""
    assert nulls.tolist() == [False] * 10 + [True]
    assert [value.data_type for value in values[:-1]] == [
        TSDataType.BOOLEAN,
        TSDataType.INT32,
        TSDataType.DATE,
        TSDataType.INT64,
        TSDataType.TIMESTAMP,
        TSDataType.FLOAT,
        TSDataType.DOUBLE,
        TSDataType.TEXT,
        TSDataType.BLOB,
        TSDataType.OBJECT,
    ]
    assert values[-1] is None
    assert values[0].value is True
    assert values[1].value == 42
    assert values[2].value == 20260101
    assert values[4].value == 1700000000123
    assert values[7].value == b"text"


def test_variant_value_converts_using_field_semantics():
    timestamp = VariantValue(TSDataType.TIMESTAMP, 1700000000123)
    field = Field(TSDataType.VARIANT, timestamp, "Asia/Shanghai", "ms")

    assert field.get_variant().get_timestamp_value() is not None
    assert field.get_variant_value().year == 2023
    assert field.get_object_value(TSDataType.VARIANT).year == 2023
    assert get_typed_point(field).year == 2023
    for original in (field, field.get_variant()):
        assert (
            Field.copy(original).get_variant_value().isoformat()
            == original.get_variant_value().isoformat()
        )


def test_session_dataset_reads_variant_rows_and_dataframes():
    result = SessionDataSet(
        sql="select v from t",
        column_name_list=["v"],
        column_type_list=["VARIANT"],
        column_name_index={"v": 0},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[_variant_block()],
        ignore_timestamp=False,
        time_out=0,
        more_data=False,
        fetch_size=2,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0],
    )

    first = result.next()
    second = result.next()
    third = result.next()
    assert first.get_fields()[0].get_data_type() == TSDataType.INT32
    assert first.get_fields()[0].get_int_value() == 42
    # The public VARIANT getters must keep the non-null value after next() unwraps the field.
    assert first.get_fields()[0].get_variant() is not None
    assert first.get_fields()[0].get_variant().get_int_value() == 42
    assert first.get_fields()[0].get_variant_value() == 42
    assert first.get_fields()[0].get_object_value(TSDataType.VARIANT) == 42
    assert second.get_fields()[0].get_data_type() == TSDataType.TEXT
    assert second.get_fields()[0].get_string_value() == "text"
    assert second.get_fields()[0].get_variant_value() == "text"
    assert third.get_fields()[0].get_data_type() == TSDataType.VARIANT
    assert third.get_fields()[0].is_null()

    result = SessionDataSet(
        sql="select v from t",
        column_name_list=["v"],
        column_type_list=["VARIANT"],
        column_name_index={"v": 0},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[_variant_block()],
        ignore_timestamp=False,
        time_out=0,
        more_data=False,
        fetch_size=2,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0],
    )
    assert result.next_df()["v"].tolist() == [42, "text"]
    assert result.next_df()["v"].tolist() == [None]

    legacy = SessionDataSet(
        sql="select v from t",
        column_name_list=["v"],
        column_type_list=["VARIANT"],
        column_name_index={"v": 0},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[_variant_block()],
        ignore_timestamp=False,
        time_out=0,
        more_data=False,
        fetch_size=2,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0],
    )
    legacy.iotdb_rpc_data_set.construct_one_data_frame()
    assert legacy.iotdb_rpc_data_set.data_frame["v"].tolist() == [42, "text", None]


def test_read_variant_column_rejects_missing_group_and_end_marker():
    payload = bytes([TSDataType.INT32]) + b"\xfe"
    with pytest.raises(Exception, match="Missing VARIANT value group"):
        read_variant_column(memoryview(payload), TSDataType.VARIANT, 1)

    payload = bytes([TSDataType.INT32]) + bytes([1]) + struct.pack(">i", 1)
    with pytest.raises(Exception, match="Missing VARIANT end marker"):
        read_variant_column(memoryview(payload), TSDataType.VARIANT, 1)


def test_read_variant_column_rejects_unexpected_group_and_truncation():
    unexpected = bytes([TSDataType.INT32, 0, 0xFE])
    with pytest.raises(Exception, match="Unexpected VARIANT value group"):
        read_variant_column(memoryview(unexpected), TSDataType.VARIANT, 1)

    truncated = bytes([TSDataType.INT32, 1, 0, 0])
    with pytest.raises(Exception, match="Truncated tsBlock value"):
        read_variant_column(memoryview(truncated), TSDataType.VARIANT, 1)


def test_variant_dtype_is_object():
    assert TSDataType.OBJECT.np_dtype() is object
    assert TSDataType.VARIANT.np_dtype() is object
    assert isinstance(np.empty(1, dtype=TSDataType.VARIANT.np_dtype()), np.ndarray)


def test_variant_field_numeric_widening_and_binary_conversion():
    values = [
        (TSDataType.INT32, 42),
        (TSDataType.DATE, 20260101),
        (TSDataType.INT64, 1700000000123),
        (TSDataType.TIMESTAMP, 1700000000123),
        (TSDataType.FLOAT, 1.25),
        (TSDataType.DOUBLE, 2.5),
    ]
    for data_type, value in values:
        field = Field(TSDataType.VARIANT, VariantValue(data_type, value)).get_variant()
        assert field.get_int_value() == np.asarray(value).astype(np.int32).item()
        assert field.get_long_value() == np.asarray(value).astype(np.int64).item()
        assert field.get_float_value() == np.float32(value)
        assert field.get_double_value() == np.float64(value)
        assert field.get_binary_value() is not None

    assert (
        Field(TSDataType.VARIANT, VariantValue(TSDataType.BOOLEAN, True))
        .get_variant()
        .get_binary_value()
        == b"true"
    )
    assert (
        Field(TSDataType.VARIANT, VariantValue(TSDataType.DATE, 20260101))
        .get_variant()
        .get_binary_value()
        == b"2026-01-01"
    )
    assert (
        Field(TSDataType.VARIANT, VariantValue(TSDataType.TEXT, b"text"))
        .get_variant()
        .get_binary_value()
        == b"text"
    )


def test_variant_non_numeric_values_are_rejected_by_numeric_getters():
    for data_type, value in ((TSDataType.BOOLEAN, True), (TSDataType.TEXT, b"text")):
        field = Field(TSDataType.VARIANT, VariantValue(data_type, value)).get_variant()
        assert field.get_int_value() is None
        assert field.get_long_value() is None
        assert field.get_float_value() is None
        assert field.get_double_value() is None


def test_ordinary_fields_keep_strict_getter_behavior():
    assert Field(TSDataType.INT32, 1).get_long_value() is None
    assert Field(TSDataType.INT64, 1).get_float_value() is None
    assert Field(TSDataType.FLOAT, 1.0).get_binary_value() is None
