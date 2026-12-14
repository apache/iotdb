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
from unittest.mock import Mock

import numpy as np
import pytest

from iotdb.Session import Session
from iotdb.table_session import TableSession
from iotdb.thrift.common.ttypes import TSStatus
from iotdb.tsfile.utils.tsblock_serde import (
    TsBlockColumnEncoding,
    read_binary_column,
    read_run_length_column,
)
from iotdb.utils.BitMap import BitMap
from iotdb.utils.Field import Field
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.NumpyTablet import NumpyTablet
from iotdb.utils.Tablet import Tablet, ColumnType
from iotdb.utils.object_column import decode_object_cell, encode_object_cell


def test_encode_decode_object_cell_roundtrip():
    payload = b"hello-object"
    cell = encode_object_cell(True, 0, payload)
    is_eof, offset, body = decode_object_cell(cell)
    assert is_eof is True
    assert offset == 0
    assert body == payload


def test_encode_object_cell_segment():
    cell = encode_object_cell(False, 512, b"ab")
    is_eof, offset, body = decode_object_cell(cell)
    assert is_eof is False
    assert offset == 512
    assert body == b"ab"


def test_tablet_add_value_object_and_pack():
    column_names = ["region_id", "plant_id", "device_id", "temperature", "file"]
    data_types = [
        TSDataType.STRING,
        TSDataType.STRING,
        TSDataType.STRING,
        TSDataType.FLOAT,
        TSDataType.OBJECT,
    ]
    column_types = [
        ColumnType.TAG,
        ColumnType.TAG,
        ColumnType.TAG,
        ColumnType.FIELD,
        ColumnType.FIELD,
    ]
    timestamps = [1]
    values = [["1", "5", "3", 37.6, None]]
    tablet = Tablet(
        "object_table", column_names, data_types, values, timestamps, column_types
    )
    tablet.add_value_object(0, 4, True, 0, b"payload-bytes")
    assert tablet.get_binary_values() == struct.pack(
        ">i1si1si1sfi?q13s",
        1,
        b"1",
        1,
        b"5",
        1,
        b"3",
        37.6,
        22,
        True,
        0,
        b"payload-bytes",
    )


def test_tablet_object_write_isolated_from_shared_rows():
    rows = [[None]]
    first = Tablet("t", ["obj"], [TSDataType.OBJECT], rows, [1])
    second = Tablet("t", ["obj"], [TSDataType.OBJECT], rows, [1])
    original = second.get_binary_values()

    first.add_value_object(0, 0, True, 0, b"x")

    assert rows == [[None]]
    assert second.get_binary_values() == original
    assert first.get_binary_values() == struct.pack(">i?q1s", 10, True, 0, b"x")


def test_numpy_tablet_object_write_isolated_from_shared_column_and_bitmap():
    column = np.array([None], dtype=object)
    bitmap = BitMap(1)
    bitmap.mark(0)
    args = ("t", ["obj"], [TSDataType.OBJECT], [column], np.array([1]), [bitmap])
    first, second = NumpyTablet(*args), NumpyTablet(*args)
    original = second.get_binary_values()

    first.add_value_object(0, 0, True, 0, b"x")

    assert column[0] is None
    assert bitmap.is_marked(0)
    assert second.get_binary_values() == original
    assert first.get_binary_values() == struct.pack(">i?q1s?", 10, True, 0, b"x", False)


def test_tablet_add_value_object_wrong_column():
    column_names = ["a"]
    data_types = [TSDataType.STRING]
    tablet = Tablet("t", column_names, data_types, [["x"]], [1])
    with pytest.raises(TypeError):
        tablet.add_value_object(0, 0, True, 0, b"x")


@pytest.mark.parametrize(
    "field_type, field_value",
    [(TSDataType.INT32, 42), (TSDataType.OBJECT, encode_object_cell(True, 0, b"x"))],
)
def test_insert_multidevice_tablet_on_one_connection(field_type, field_value):
    tablet = Tablet(
        "t",
        ["tag", "value"],
        [TSDataType.STRING, field_type],
        [["a", field_value], ["b", field_value]],
        [1, 2],
        [ColumnType.TAG, ColumnType.FIELD],
    )
    session = Session("localhost", 6667)
    connection = Mock(session_id=1)
    connection.client.insertTablet.return_value = TSStatus(code=200)
    session.get_connection = Mock(return_value=connection)
    TableSession(session_pool=Mock(get_session=Mock(return_value=session))).insert(
        tablet
    )

    connection.client.insertTablet.assert_called_once()
    request = connection.client.insertTablet.call_args[0][0]
    assert request.size == 2
    assert request.columnCategories == [ColumnType.TAG, ColumnType.FIELD]
    assert request.values == tablet.get_binary_values()


def test_read_object_query_result():
    value = struct.pack(">q", 255) + b"\x00\x00\x00\x80"
    serialized = memoryview(struct.pack(">Bi", 0, len(value)) + value)
    values, nulls, remaining = read_binary_column(serialized, TSDataType.OBJECT, 1)

    assert values.tolist() == [value]
    assert nulls is None
    assert not remaining
    field = Field.get_field(values[0], TSDataType.OBJECT)
    assert field.get_object_value(TSDataType.OBJECT) == value
    assert str(field) == repr(value)


def test_rle_object_preserves_trailing_zero_bytes():
    value = b"object\xff\x00\x00"
    header = struct.pack(">BBi", TsBlockColumnEncoding.PLAIN_BINARY, 0, len(value))
    values, _, _ = read_run_length_column(
        memoryview(header + value), TSDataType.OBJECT, 2
    )
    assert values.tolist() == [value, value]


def test_numpy_tablet_object_with_marked_null():
    tablet = NumpyTablet(
        "t", ["obj"], [TSDataType.OBJECT], [np.array([None, None])], np.array([1, 2])
    )
    tablet.add_value_object(0, 0, True, 0, b"x")
    with pytest.raises(TypeError, match="OBJECT column must be bytes"):
        tablet.get_binary_values()

    tablet.mark_none_value(0, 1)
    assert tablet.get_binary_values() == struct.pack(
        ">i?q1si?B", 10, True, 0, b"x", 0, True, 2
    )


def test_numpy_tablet_overwrites_marked_null_object():
    tablet = NumpyTablet(
        "t", ["obj"], [TSDataType.OBJECT], [np.array([None, None])], np.array([1, 2])
    )
    tablet.mark_none_value(0, 0)
    tablet.mark_none_value(0, 1)
    tablet.add_value_object(1, 0, True, 0, b"x")

    request = Session("localhost", 6667).gen_insert_relational_tablet_req(tablet)
    assert request is not None
    assert request.measurements == ["obj"]
    assert request.values == struct.pack(">ii?q1s?B", 0, 10, True, 0, b"x", True, 1)


def test_numpy_tablet_object_with_fixed_width_array():
    tablet = NumpyTablet(
        "t", ["obj"], [TSDataType.OBJECT], [np.array([b""], dtype="S1")], np.array([1])
    )
    tablet.add_value_object(0, 0, True, 256, b"x\x00")
    assert tablet.get_binary_values() == struct.pack(">i?q2s", 11, True, 256, b"x\x00")
