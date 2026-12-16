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

from unittest.mock import Mock

import pytest

from iotdb.Session import Session
from iotdb.thrift.common.ttypes import TSStatus


@pytest.mark.parametrize(
    "insert, aligned",
    [(Session.insert_str_record, False), (Session.insert_aligned_str_record, True)],
)
def test_insert_str_record_filters_none(insert, aligned):
    session = Session("localhost", 6667)
    connection = Mock(session_id=1)
    session.get_connection = Mock(return_value=connection)
    send = connection.client.insertStringRecord
    send.return_value = TSStatus(code=200)

    insert(session, "root.sg.d1", 1, ["s1", "s2", "s3", "s4"], [None, "ok", "", None])

    send.assert_called_once()
    request = send.call_args[0][0]
    assert request.measurements == ["s2", "s3"]
    assert request.values == ["ok", ""]
    assert request.isAligned is aligned


@pytest.mark.parametrize(
    "insert", [Session.insert_str_record, Session.insert_aligned_str_record]
)
def test_insert_str_record_skips_all_none(insert):
    session = Session("localhost", 6667)
    session.get_connection = Mock()

    insert(session, "root.sg.d1", 1, ["s1", "s2"], [None, None])

    session.get_connection.assert_not_called()


def test_insert_str_record_checks_lengths_before_filtering():
    session = Session("localhost", 6667)

    with pytest.raises(RuntimeError, match="length of measurements"):
        session.insert_str_record("root.sg.d1", 1, ["s1"], ["ok", None])


def test_one_device_string_request_sorts_stably_by_timestamp():
    session = Session("localhost", 6667)
    times = [3, 1, 1]

    request = session.gen_insert_string_records_of_one_device_request(
        "root.sg.d1",
        times,
        [["s3"], ["s1", "s2"], ["s1"]],
        [["30"], ["20", "21"], ["10"]],
        have_sorted=False,
    )

    assert request.timestamps == [1, 1, 3]
    assert request.measurementsList == [["s1", "s2"], ["s1"], ["s3"]]
    assert request.valuesList == [["20", "21"], ["10"], ["30"]]
    assert times == [3, 1, 1]
