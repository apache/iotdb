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

from iotdb.Session import Session, SessionConnection
from iotdb.table_session import TableSession
from iotdb.thrift.common.ttypes import TSStatus
from iotdb.thrift.rpc.IClientRPCService import Client
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.Tablet import ColumnType, Tablet


def test_insert_multi_device_tablet_sends_single_request(monkeypatch):
    client = Mock(spec=Client)
    client.insertTablet.return_value = TSStatus(code=200)
    session = Session.init_from_node_urls(["127.0.0.1:6667"])
    connection = SessionConnection(client, Mock(), 101, 202)
    monkeypatch.setattr(session, "init_connection", Mock(return_value=connection))
    session.open()
    pool = Mock()
    pool.get_session.return_value = session
    table_session = TableSession(session_pool=pool)
    tablet = Tablet(
        "metrics",
        ["device", "value"],
        [TSDataType.STRING, TSDataType.INT32],
        [["a", 1], ["b", None], ["a", 3]],
        [1, 2, 3],
        [ColumnType.TAG, ColumnType.FIELD],
    )

    table_session.insert(tablet)

    client.insertTablet.assert_called_once()
    request = client.insertTablet.call_args[0][0]
    assert request.sessionId == 101
    assert request.size == 3
    assert request.timestamps == tablet.get_binary_timestamps()
    assert request.values == tablet.get_binary_values()
