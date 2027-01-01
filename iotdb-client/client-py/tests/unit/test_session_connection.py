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

import importlib
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from thrift.transport import TTransport

from iotdb.Session import Session
from iotdb.SessionPool import PoolConfig, SessionPool
from iotdb.table_session_pool import TableSessionPool, TableSessionPoolConfig
from iotdb.thrift.common.ttypes import TSStatus
from iotdb.utils.exception import IoTDBConnectionException, StatementExecutionException


class FakeSocket:
    def setTimeout(self, timeout):
        self.timeout = timeout


class FakeTransport:
    def __init__(self, socket):
        self.socket = socket
        self.opened = False

    def isOpen(self):
        return self.opened

    def open(self):
        self.opened = True

    def close(self):
        self.opened = False


@pytest.mark.parametrize(
    "status_code,status_message",
    [
        (801, "Authentication failed."),
        (822, "Account is blocked due to consecutive failed logins."),
    ],
)
def test_session_does_not_retry_iotdb_status_error(
    monkeypatch, status_code, status_message
):
    session_module = importlib.import_module("iotdb.Session")

    class RejectingClient:
        open_session_calls = 0

        def __init__(self, protocol):
            pass

        def openSession(self, request):
            RejectingClient.open_session_calls += 1
            return SimpleNamespace(
                status=TSStatus(code=status_code, message=status_message)
            )

    monkeypatch.setattr(
        session_module.TSocket, "TSocket", lambda host, port: FakeSocket()
    )
    monkeypatch.setattr(session_module.TTransport, "TFramedTransport", FakeTransport)
    monkeypatch.setattr(session_module, "Client", RejectingClient)

    session = session_module.Session.init_from_node_urls(
        ["127.0.0.1:6667"], user="test", password="wrong"
    )

    with pytest.raises(StatementExecutionException) as exc_info:
        session.open()

    assert str(exc_info.value) == f"{status_code}: {status_message}"
    assert RejectingClient.open_session_calls == 1


def test_set_time_zone_keeps_last_accepted_zone_on_error(monkeypatch):
    session_module = importlib.import_module("iotdb.Session")
    client = Mock(spec=session_module.Client)
    client.setTimeZone.side_effect = [
        TSStatus(code=200),
        TSStatus(code=703, message="Unknown time-zone ID: Invalid/Zone"),
    ]
    session = session_module.Session("127.0.0.1", 6667, zone_id="UTC")
    connection = session_module.SessionConnection(client, Mock(), 1, 2)
    monkeypatch.setattr(session, "init_connection", Mock(return_value=connection))
    session.open()

    assert session.set_time_zone("Asia/Shanghai") is None
    assert session.get_time_zone() == "Asia/Shanghai"

    with pytest.raises(StatementExecutionException) as exc_info:
        session.set_time_zone("Invalid/Zone")

    assert str(exc_info.value) == "703: Unknown time-zone ID: Invalid/Zone"
    assert session.get_time_zone() == "Asia/Shanghai"
    session.close()


def test_session_retries_transport_error(monkeypatch):
    session_module = importlib.import_module("iotdb.Session")

    class FailingClient:
        open_session_calls = 0

        def __init__(self, protocol):
            pass

        def openSession(self, request):
            FailingClient.open_session_calls += 1
            raise TTransport.TTransportException(message="Network is unavailable.")

    monkeypatch.setattr(
        session_module.TSocket, "TSocket", lambda host, port: FakeSocket()
    )
    monkeypatch.setattr(session_module.TTransport, "TFramedTransport", FakeTransport)
    monkeypatch.setattr(session_module, "Client", FailingClient)

    session = session_module.Session.init_from_node_urls(
        ["127.0.0.1:6667"], user="test", password="wrong"
    )

    with pytest.raises(session_module.IoTDBConnectionException):
        session.open()

    assert FailingClient.open_session_calls == 1 + session.RETRY_NUM


@pytest.mark.parametrize("dialect", ["tree", "table"])
@pytest.mark.parametrize("max_retry", [0, 1, 5])
def test_pool_honors_max_retry_on_open(monkeypatch, dialect, max_retry):
    connect = Mock(side_effect=IoTDBConnectionException("offline"))
    monkeypatch.setattr(Session, "init_connection", connect)
    node_urls = ["127.0.0.1:6667"]
    if dialect == "table":
        pool = TableSessionPool(
            TableSessionPoolConfig(node_urls=node_urls, max_retry=max_retry)
        )
    else:
        config = PoolConfig(node_urls=node_urls, max_retry=max_retry)
        pool = SessionPool(config, max_pool_size=1, wait_timeout_in_ms=1000)

    with pytest.raises(IoTDBConnectionException):
        pool.get_session()

    assert connect.call_count == 1 + max_retry


def test_reconnect_rounds_are_local_to_each_session(monkeypatch):
    connect = Mock()
    monkeypatch.setattr(Session, "init_connection", connect)
    node_urls = ["127.0.0.1:6667", "127.0.0.1:6668"]
    pool = SessionPool(PoolConfig(node_urls=node_urls, max_retry=1), 1, 1000)
    default_pool = SessionPool(PoolConfig(node_urls=node_urls), 1, 1000)
    pooled = pool.get_session()
    default_pooled = default_pool.get_session()
    standalone = Session.init_from_node_urls(node_urls)
    standalone.open()

    connect.side_effect = IoTDBConnectionException("offline")
    for session, rounds in [(pooled, 1), (default_pooled, 3), (standalone, 3)]:
        connect.reset_mock()
        assert not session.reconnect()
        assert connect.call_count == rounds * len(node_urls)
