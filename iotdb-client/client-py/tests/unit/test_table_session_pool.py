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

from contextlib import closing, contextmanager
from unittest.mock import Mock, patch

import pytest
from thrift.transport import TTransport

from iotdb.Session import Session, SessionConnection
from iotdb.SessionPool import PoolConfig, SessionPool
from iotdb.thrift.common.ttypes import TEndPoint, TSStatus
from iotdb.thrift.rpc.ttypes import TSCloseSessionReq, TSExecuteStatementResp
from iotdb.utils.exception import IoTDBConnectionException, StatementExecutionException


@contextmanager
def table_pool(database, *connections):
    config = PoolConfig(node_urls=["127.0.0.1:6667"], enable_redirection=True)
    pool = SessionPool(config, max_pool_size=1, wait_timeout_in_ms=0)
    pool.sql_dialect = "table"
    pool.database = database
    with patch.object(Session, "init_connection", side_effect=connections), closing(
        pool
    ):
        yield pool


def success(**fields):
    return TSExecuteStatementResp(status=TSStatus(code=200), **fields)


def statements(connection):
    calls = connection.client.executeUpdateStatementV2.call_args_list
    return [call[0][0].statement for call in calls]


def test_single_database_reuse_needs_no_reset():
    connection = SessionConnection(Mock(), Mock(), 1, 1)
    connection.client.executeQueryStatementV2.return_value = success(
        tableModel=True, columns=["v"], dataTypeList=["INT32"], queryResult=[]
    )
    connection.client.closeOperation.return_value = TSStatus(code=200)
    connection.client.executeUpdateStatementV2.return_value = success()
    insert = "INSERT INTO t(time, v) VALUES (1, 42)"
    with table_pool("pool_a", connection) as pool:
        session = pool.get_session()
        session.execute_query_statement("SELECT v FROM t").close_operation_handle()
        session.execute_non_query_statement(insert)
        pool.put_back(session)
        assert pool.get_session() is session
        assert session.database == "pool_a"
        pool.put_back(session)
        assert statements(connection) == [insert]


@pytest.mark.parametrize(
    "database, redirected_sql", [(None, ["USE pool_b"]), ("POOL_B", [])]
)
def test_reuse_skips_unnecessary_use(database, redirected_sql):
    connection = SessionConnection(Mock(), Mock(), 1, 1)
    redirected = SessionConnection(Mock(), Mock(), 2, 2)
    connection.client.executeUpdateStatementV2.return_value = success(database="pool_b")
    redirected.client.executeUpdateStatementV2.return_value = success(database="pool_b")
    with table_pool(database, connection, redirected) as pool:
        session = pool.get_session()
        session.handle_redirection("t", TEndPoint("127.0.0.2", 6667))
        session.execute_non_query_statement("USE pool_b")
        pool.put_back(session)
        assert pool.get_session() is session
        assert session.database == "pool_b"
        assert statements(connection) == ["USE pool_b"]
        assert statements(redirected) == redirected_sql
        pool.put_back(session)


@pytest.mark.parametrize(
    "method, rpc",
    [
        ("execute_statement", "executeStatementV2"),
        ("execute_query_statement", "executeQueryStatementV2"),
    ],
)
def test_reuse_tracks_use_from_other_statement_rpcs(method, rpc):
    connection = SessionConnection(Mock(), Mock(), 1, 1)
    getattr(connection.client, rpc).return_value = success(database="pool_b")
    connection.client.executeUpdateStatementV2.return_value = success(database="pool_a")
    with table_pool("pool_a", connection) as pool:
        session = pool.get_session()
        # USE has no result set, even when the server accepts it via the query RPC.
        with patch("iotdb.Session.SessionDataSet"):
            getattr(session, method)("USE pool_b")
        pool.put_back(session)
        assert statements(connection) == ['USE "pool_a"']
        reused = pool.get_session()
        assert reused.database == "pool_a"
        pool.put_back(reused)


@pytest.mark.parametrize("database", ["pool_a", None])
def test_return_restores_dialect_before_database(database):
    primary = SessionConnection(Mock(), Mock(), 1, 1)
    redirected = SessionConnection(Mock(), Mock(), 2, 2)
    responses = [
        success(tableModel=False, operationType="dropDB" if database else None),
        success(tableModel=True),
    ]
    expected = ["SET SQL_DIALECT=TREE", "SET SQL_DIALECT=table"]
    if database:
        responses.append(success(database=database))
        expected.append('USE "pool_a"')
    primary.client.executeUpdateStatementV2.side_effect = responses
    redirected.client.executeUpdateStatementV2.side_effect = responses
    with table_pool(database, primary, redirected) as pool:
        session = pool.get_session()
        session.handle_redirection("t", TEndPoint("127.0.0.2", 6667))
        session.execute_non_query_statement("SET SQL_DIALECT=TREE")
        assert session.sql_dialect == "tree"
        assert session.database is None
        pool.put_back(session)
        assert statements(primary) == expected
        assert statements(redirected) == expected
        assert pool.get_session() is session
        assert session.sql_dialect == "table"
        assert session.database == database
        pool.put_back(session)


@pytest.mark.parametrize("code", [200, 500])
def test_return_restores_dropped_database_even_on_error(code):
    connection = SessionConnection(Mock(), Mock(), 1, 1)
    connection.client.executeUpdateStatementV2.side_effect = [
        TSExecuteStatementResp(status=TSStatus(code=code), operationType="dropDB"),
        success(),
        success(database="pool_a"),
    ]
    with table_pool("pool_a", connection) as pool:
        session = pool.get_session()
        if code == 200:
            session.execute_non_query_statement("DROP DATABASE pool_a")
        else:
            with pytest.raises(StatementExecutionException):
                session.execute_non_query_statement("DROP DATABASE pool_a")
        assert session.database is None
        session.execute_non_query_statement("CREATE DATABASE pool_a")
        pool.put_back(session)
        assert statements(connection)[-1] == 'USE "pool_a"'
        assert session.database == "pool_a"


def test_failed_reset_discards_session_and_releases_pool_slot(caplog):
    first = SessionConnection(Mock(), Mock(), 1, 1)
    replacement = SessionConnection(Mock(), Mock(), 2, 2)
    first.client.executeUpdateStatementV2.side_effect = [
        success(database="pool_b"),
        TSExecuteStatementResp(
            status=TSStatus(code=500, message="Unknown database pool_a")
        ),
    ]
    first.client.closeSession.side_effect = TTransport.TTransportException()
    with table_pool("pool_a", first, replacement) as pool:
        session = pool.get_session()
        session.execute_non_query_statement("USE pool_b")
        pool.put_back(session)
        assert any(
            record.levelname == "WARNING"
            and "Unknown database pool_a" in record.message
            for record in caplog.records
        )
        first.transport.close.assert_called_once()
        next_session = pool.get_session()
        assert next_session is not session
        assert next_session.database == "pool_a"
        pool.put_back(next_session)


@pytest.mark.parametrize("error", [IoTDBConnectionException, RuntimeError])
def test_return_propagates_reset_error_even_if_close_fails(error):
    first = SessionConnection(Mock(), Mock(), 1, 1)
    replacement = SessionConnection(Mock(), Mock(), 2, 2)
    first.client.executeUpdateStatementV2.side_effect = [
        success(database="pool_b"),
        error("reset failed"),
    ]
    first.client.closeSession.side_effect = AttributeError("close failed")
    with table_pool("pool_a", first, replacement) as pool:
        session = pool.get_session()
        session.execute_non_query_statement("USE pool_b")
        with pytest.raises(error, match="reset failed"):
            pool.put_back(session)
        first.transport.close.assert_called_once()
        next_session = pool.get_session()
        assert next_session is not session
        pool.put_back(next_session)


def test_pool_closed_during_reset_discards_returned_session():
    connection = SessionConnection(Mock(), Mock(), 1, 1)
    with table_pool("pool_a", connection) as pool:
        session = pool.get_session()
        execute = connection.client.executeUpdateStatementV2
        execute.return_value = success(database="pool_b")
        session.execute_non_query_statement("USE pool_b")

        def reset(request):
            pool.close()
            return success(database="pool_a")

        execute.side_effect = reset
        pool.put_back(session)
        assert not session.is_open()
        connection.transport.close.assert_called_once()


def test_reset_evicts_redirected_connection_that_rejects_use():
    primary = SessionConnection(Mock(), Mock(), 1, 1)
    redirected = SessionConnection(Mock(), Mock(), 2, 2)
    primary.client.executeUpdateStatementV2.side_effect = [
        success(database="pool_b"),
        success(database="pool_a"),
    ]
    redirected.client.executeUpdateStatementV2.return_value = TSExecuteStatementResp(
        status=TSStatus(code=500, message="Unknown database pool_a")
    )
    with table_pool("pool_a", primary, redirected) as pool:
        session = pool.get_session()
        session.execute_non_query_statement("USE pool_b")
        session.handle_redirection("t", TEndPoint("127.0.0.2", 6667))
        assert session.get_connection("t") is redirected
        pool.put_back(session)
        reused = pool.get_session()
        assert reused is session
        assert reused.database == "pool_a"
        assert reused.get_connection("t") is primary
        redirected.client.closeSession.assert_called_once_with(TSCloseSessionReq(2))
        redirected.transport.close.assert_called_once()
        pool.put_back(reused)


def test_database_change_allows_retrying_a_failed_redirect():
    primary = SessionConnection(Mock(), Mock(), 1, 1)
    redirected = SessionConnection(Mock(), Mock(), 2, 2)
    primary.client.executeUpdateStatementV2.return_value = success(database="pool_b")
    endpoint = TEndPoint("127.0.0.2", 6667)
    with table_pool(None, primary, IoTDBConnectionException(), redirected) as pool:
        session = pool.get_session()
        session.handle_redirection("t", endpoint)
        assert session.get_connection("t") is primary
        session.execute_non_query_statement("USE pool_b")
        session.handle_redirection("t", endpoint)
        assert session.get_connection("t") is redirected
        pool.put_back(session)


def test_close_skips_failed_redirect():
    primary = SessionConnection(Mock(), Mock(), 1, 1)
    with table_pool("pool_a", primary, IoTDBConnectionException()) as pool:
        session = pool.get_session()
        session.handle_redirection("t", TEndPoint("127.0.0.2", 6667))
        pool.put_back(session)
    primary.transport.close.assert_called_once()
