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

import pandas as pd
import pytest

from iotdb.Session import Session, SessionConnection
from iotdb.thrift.common.ttypes import TSStatus
from iotdb.thrift.rpc.IClientRPCService import Client
from iotdb.thrift.rpc.ttypes import TSExecuteStatementResp, TSFetchResultsResp
from iotdb.utils.SessionDataSet import SessionDataSet

EMPTY_BLOCK = struct.pack(">iBBiBBB???", 2, 1, 2, 0, 2, 1, 2, False, False, False)


def _timestamp_block(first_time, null_second_value=False):
    # Two rows with an INT32 value and a TIMESTAMP stored as INT64.
    header = struct.pack(">iBBiBBB", 2, 1, 2, 2, 2, 1, 2)
    times = struct.pack(">?qq", False, first_time, first_time + 1)
    if null_second_value:
        values = struct.pack(">?Bi", True, 0x40, 42)
    else:
        values = struct.pack(">?ii", False, 42, 43)
    # The second timestamp is null, so only the first value is encoded.
    timestamps = struct.pack(">?Bq", True, 0x40, 1700000000123)
    return header + times + values + timestamps


def _result_with_timestamp(ignore_timestamp, blocks=None, client=None):
    return SessionDataSet(
        sql="select v, ts from root.test.d",
        column_name_list=["v", "ts"],
        column_type_list=["INT32", "TIMESTAMP"],
        column_name_index={"v": 0, "ts": 1},
        query_id=1,
        statement_id=1,
        client=client,
        session_id=1,
        query_result=[_timestamp_block(1)] if blocks is None else blocks,
        ignore_timestamp=ignore_timestamp,
        time_out=0,
        more_data=client is not None,
        fetch_size=100,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0, 1],
    )


@pytest.mark.parametrize(
    "method,rpc_method",
    [
        ("execute_query_statement", "executeQueryStatementV2"),
        ("execute_statement", "executeStatementV2"),
    ],
)
@pytest.mark.parametrize(
    "zone,expected",
    [
        ("Asia/Shanghai", "2023-11-15T06:13:20.123+08:00"),
        ("Z", "2023-11-14T22:13:20.123+00:00"),
        ("GMT-05:30", "2023-11-14T16:43:20.123-05:30"),
    ],
)
def test_query_time_zone_is_scoped_to_result(
    monkeypatch, method, rpc_method, zone, expected
):
    client = Mock(spec=Client)
    client.closeOperation.return_value = TSStatus(code=200)
    session = Session("127.0.0.1", 6667, zone_id="Asia/Tokyo")
    session.sql_dialect = "table"
    connection = SessionConnection(client, Mock(), 1, 2)
    monkeypatch.setattr(session, "init_connection", Mock(return_value=connection))
    session.open()
    query = getattr(session, method)

    def response(query_zone):
        return TSExecuteStatementResp(
            status=TSStatus(code=200),
            queryId=3,
            columns=["v", "ts"],
            dataTypeList=["INT32", "TIMESTAMP"],
            queryResult=[_timestamp_block(1)],
            ignoreTimeStamp=True,
            moreData=False,
            timeZoneInSql=query_zone,
        )

    getattr(client, rpc_method).side_effect = [
        response(zone),
        response(zone),
        response(None),
    ]
    sql = f"SELECT v, ts FROM t TZ('{zone}')"
    with query(sql) as result:
        assert result.next().get_fields()[1].get_string_value() == expected
    with query(sql) as result:
        timestamp = result.todf()["ts"].iloc[0]
        assert timestamp.isoformat(timespec="milliseconds") == expected
    with query("SELECT v, ts FROM t") as result:
        assert (
            result.next().get_fields()[1].get_string_value()
            == "2023-11-15T07:13:20.123+09:00"
        )
    session.close()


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
    result = _result_with_timestamp(
        False, [EMPTY_BLOCK, _timestamp_block(1), _timestamp_block(3)]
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
    assert result.has_next_df()
    assert result.next_df()["Time"].tolist() == [2]
    assert not result.has_next_df()
    assert result.next() is None


@pytest.mark.parametrize("read_frame", [SessionDataSet.todf, SessionDataSet.next_df])
def test_dataframe_preserves_trailing_nuls(read_frame):
    def binary_values(*values):
        return b"".join(struct.pack(">i", len(value)) + value for value in values)

    # TEXT and STRING are both encoded as binary columns in the TsBlock.
    header = struct.pack(">iBBiBBB", 2, 5, 5, 3, 2, 3, 3)
    times = struct.pack(">?qqq", False, 1, 2, 3)
    text = struct.pack(">?", False) + binary_values(b"a\x00", b"\x00", b"")
    # The second STRING value is SQL NULL.
    strings = struct.pack(">?B", True, 0x40) + binary_values(
        "温度\x00\x00".encode("utf-8"), b"a\x00b"
    )
    result = SessionDataSet(
        sql="select s1, s2 from root.test.d",
        column_name_list=["s1", "s2"],
        column_type_list=["TEXT", "STRING"],
        column_name_index={"s1": 0, "s2": 1},
        query_id=1,
        statement_id=1,
        client=None,
        session_id=1,
        query_result=[header + times + text + strings],
        ignore_timestamp=False,
        time_out=0,
        more_data=False,
        fetch_size=100,
        zone_id="Asia/Shanghai",
        time_precision="ms",
        column_index_2_tsblock_column_index_list=[0, 1],
    )

    frame = read_frame(result)
    assert frame["s1"].tolist() == ["a\x00", "\x00", ""]
    assert frame.at[0, "s2"] == "温度\x00\x00"
    assert pd.isna(frame.at[1, "s2"])
    assert frame.at[2, "s2"] == "a\x00b"


@pytest.mark.parametrize("max_rows", [2, 3, None])
def test_pop_rows_then_todf(max_rows):
    result = _result_with_timestamp(False, [_timestamp_block(1), _timestamp_block(3)])
    rows = result.iotdb_rpc_data_set._pop_rows(max_rows)
    times = [1, 2, 3, 4]
    assert [row[0] for row in rows] == times[:max_rows]
    assert result.todf()["Time"].tolist() == times[len(rows) :]


def test_has_next_df_skips_empty_blocks():
    result = _result_with_timestamp(
        False, [EMPTY_BLOCK, _timestamp_block(1), EMPTY_BLOCK]
    )
    assert result.has_next_df()
    assert result.next().get_timestamp() == 1
    assert result.next().get_timestamp() == 2
    assert not result.has_next_df()
    assert result.next_df() is None


def test_todf_ignores_empty_block_before_nullable_int():
    block = _timestamp_block(1, null_second_value=True)
    result = _result_with_timestamp(False, [EMPTY_BLOCK, block])
    expected = _result_with_timestamp(False, [block]).todf()
    assert expected["v"].dtype == "Int32"
    pd.testing.assert_frame_equal(result.todf(), expected)


def test_next_df_skips_empty_rpc_page():
    client = Mock()
    client.fetchResultsV2.return_value = TSFetchResultsResp(
        status=TSStatus(code=200),
        hasResultSet=True,
        queryResult=[_timestamp_block(1)],
        moreData=False,
    )
    result = _result_with_timestamp(False, [EMPTY_BLOCK], client)
    pd.testing.assert_frame_equal(
        result.next_df(), _result_with_timestamp(False).todf()
    )
    client.fetchResultsV2.assert_called_once()


def test_todf_after_construct_one_data_frame_clears_query_result():
    result = _result_with_timestamp(False)
    assert result.has_next()
    result.iotdb_rpc_data_set.construct_one_data_frame()
    assert result.todf()["Time"].tolist() == [1, 2]
