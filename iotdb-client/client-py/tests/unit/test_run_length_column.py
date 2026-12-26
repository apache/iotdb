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

import pytest

from iotdb.utils.SessionDataSet import SessionDataSet


@pytest.fixture
def constant_int32_result():
    # One INT32 column, two rows. The time column is plain INT64 and the
    # value column uses RLE with a single non-null INT32 inside it.
    header = struct.pack(">iBiBB", 1, 1, 2, 2, 4)
    timestamps = struct.pack(">?qq", False, 1, 2)
    constant = struct.pack(">B?i", 1, False, 42)
    return SessionDataSet(
        sql="select 42 as v from t",
        column_name_list=["v"],
        column_type_list=["INT32"],
        column_name_index={"v": 0},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[header + timestamps + constant],
        ignore_timestamp=True,
        time_out=0,
        more_data=False,
        fetch_size=100,
        zone_id="UTC",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0],
    )


def test_run_length_int32_rows(constant_int32_result):
    values = []
    while constant_int32_result.has_next():
        row = constant_int32_result.next()
        values.append(row.get_fields()[0].get_int_value())
    assert values == [42, 42]


def test_run_length_int32_dataframe(constant_int32_result):
    assert constant_int32_result.todf()["v"].tolist() == [42, 42]


@pytest.fixture
def constant_binary_result():
    # Two rows with RLE-encoded STRING and TEXT columns, each backed by one binary value.
    header = struct.pack(">iBBiBBB", 2, 5, 5, 2, 2, 4, 4)
    timestamps = struct.pack(">?qq", False, 1, 2)
    string = struct.pack(">B?i", 3, False, 2) + b"a\x00"
    text = struct.pack(">B?i", 3, False, 1) + b"\x00"
    return SessionDataSet(
        sql="select 'a\x00' as s, '\x00' as z from t",
        column_name_list=["s", "z"],
        column_type_list=["STRING", "TEXT"],
        column_name_index={"s": 0, "z": 1},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[header + timestamps + string + text],
        ignore_timestamp=True,
        time_out=0,
        more_data=False,
        fetch_size=100,
        zone_id="UTC",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0, 1],
    )


def test_run_length_rows_preserve_trailing_nuls(constant_binary_result):
    rows = []
    while constant_binary_result.has_next():
        row = constant_binary_result.next()
        rows.append([field.get_string_value() for field in row.get_fields()])
    assert rows == [["a\x00", "\x00"], ["a\x00", "\x00"]]


@pytest.mark.parametrize("read_frame", [SessionDataSet.todf, SessionDataSet.next_df])
def test_run_length_dataframe_preserves_trailing_nuls(
    constant_binary_result, read_frame
):
    frame = read_frame(constant_binary_result)
    assert frame["s"].tolist() == ["a\x00", "a\x00"]
    assert frame["z"].tolist() == ["\x00", "\x00"]
