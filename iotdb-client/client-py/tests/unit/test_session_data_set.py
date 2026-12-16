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

import pandas as pd
import pytest

from iotdb.utils.SessionDataSet import SessionDataSet


def _timestamp_block(first_time):
    # Two rows with an INT32 value and a TIMESTAMP stored as INT64.
    header = struct.pack(">iBBiBBB", 2, 1, 2, 2, 2, 1, 2)
    times = struct.pack(">?qq", False, first_time, first_time + 1)
    values = struct.pack(">?ii", False, 42, 43)
    # The second timestamp is null, so only the first value is encoded.
    timestamps = struct.pack(">?Bq", True, 0x40, 1700000000123)
    return header + times + values + timestamps


def _result_with_timestamp(ignore_timestamp, blocks=None):
    return SessionDataSet(
        sql="select v, ts from root.test.d",
        column_name_list=["v", "ts"],
        column_type_list=["INT32", "TIMESTAMP"],
        column_name_index={"v": 0, "ts": 1},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[_timestamp_block(1)] if blocks is None else blocks,
        ignore_timestamp=ignore_timestamp,
        time_out=0,
        more_data=False,
        fetch_size=100,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0, 1],
    )


@pytest.mark.parametrize("ignore_timestamp", [False, True])
def test_next_preserves_previous_row(ignore_timestamp):
    result = _result_with_timestamp(ignore_timestamp)
    first = result.next()
    second = result.next()

    assert first.get_timestamp() == (0 if ignore_timestamp else 1)
    assert first.get_fields()[0].get_int_value() == 42
    assert first.get_fields()[1].get_string_value() == "2023-11-15T06:13:20.123+08:00"
    assert second.get_timestamp() == (0 if ignore_timestamp else 2)
    assert second.get_fields()[0].get_int_value() == 43
    assert second.get_fields()[1].is_null()


@pytest.mark.parametrize("ignore_timestamp", [False, True])
@pytest.mark.parametrize("read_first", [False, True])
def test_todf_after_has_next(ignore_timestamp, read_first):
    expected = _result_with_timestamp(ignore_timestamp).todf()
    result = _result_with_timestamp(ignore_timestamp)
    if read_first:
        assert result.next().get_fields()[0].get_int_value() == 42
        expected = expected.iloc[1:].reset_index(drop=True)

    assert result.has_next()
    assert result.has_next()
    pd.testing.assert_frame_equal(result.todf(), expected)
    assert not result.has_next()
    assert result.todf().empty


def test_todf_after_has_next_across_blocks():
    empty = struct.pack(">iBBiBBB???", 2, 1, 2, 0, 2, 1, 2, False, False, False)
    result = _result_with_timestamp(
        False, [empty, _timestamp_block(1), _timestamp_block(3)]
    )
    assert result.has_next()
    assert result.todf()["Time"].tolist() == [1, 2, 3, 4]
    assert result.next() is None


def test_next_df_after_has_next():
    result = _result_with_timestamp(False)
    result.set_fetch_size(1)
    assert result.has_next()
    assert result.has_next_df()
    assert result.next_df()["Time"].tolist() == [1]
    assert result.next_df()["Time"].tolist() == [2]
    assert not result.has_next_df()
    assert result.next() is None
