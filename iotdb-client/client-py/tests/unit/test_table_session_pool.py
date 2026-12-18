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

from contextlib import closing
from unittest.mock import Mock, patch

import pytest
from thrift.transport import TTransport

from iotdb.Session import Session, SessionConnection
from iotdb.SessionPool import PoolConfig, SessionPool
from iotdb.thrift.common.ttypes import TEndPoint, TSStatus
from iotdb.thrift.rpc.ttypes import TSExecuteStatementResp
from iotdb.utils.exception import StatementExecutionException


def table_pool(database):
    config = PoolConfig(node_urls=["127.0.0.1:6667"], enable_redirection=True)
    pool = SessionPool(config, max_pool_size=1, wait_timeout_in_ms=0)
    pool.sql_dialect = "table"
    pool.database = database
    return pool


def use_response(database):
    return TSExecuteStatementResp(status=TSStatus(code=200), database=database)


@pytest.mark.parametrize("database", [None, "POOL_B"])
def test_reuse_skips_unnecessary_use(database):
    connection = SessionConnection(Mock(), Mock(), 1, 1)
    execute = connection.client.executeUpdateStatementV2
    execute.return_value = use_response("pool_b")
    with patch.object(Session, "init_connection", return_value=connection), closing(
        table_pool(database)
    ) as pool:
        session = pool.get_session()
        session.execute_non_query_statement("USE pool_b")
        pool.put_back(session)
        assert pool.get_session() is session
        assert session.database == "pool_b"
        execute.assert_called_once()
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
    getattr(connection.client, rpc).return_value = use_response("pool_b")
    reset = connection.client.executeUpdateStatementV2
    reset.return_value = use_response("pool_a")
    with patch.object(Session, "init_connection", return_value=connection), closing(
        table_pool("pool_a")
    ) as pool:
        session = pool.get_session()
        # USE has no result set, even when the server accepts it via the query RPC.
        with patch("iotdb.Session.SessionDataSet"):
            getattr(session, method)("USE pool_b")
        pool.put_back(session)
        reused = pool.get_session()
        assert reset.call_args[0][0].statement == 'USE "pool_a"'
        assert reused.database == "pool_a"
        pool.put_back(reused)


def test_failed_reset_discards_session_and_releases_pool_slot():
    first = SessionConnection(Mock(), Mock(), 1, 1)
    replacement = SessionConnection(Mock(), Mock(), 2, 2)
    first.client.executeUpdateStatementV2.side_effect = [
        use_response("pool_b"),
        TSExecuteStatementResp(
            status=TSStatus(code=500, message="Unknown database pool_a")
        ),
    ]
    first.client.closeSession.side_effect = TTransport.TTransportException()
    with patch.object(
        Session, "init_connection", side_effect=[first, replacement]
    ), closing(table_pool("pool_a")) as pool:
        session = pool.get_session()
        session.execute_non_query_statement("USE pool_b")
        pool.put_back(session)
        with pytest.raises(
            StatementExecutionException, match="Unknown database pool_a"
        ):
            pool.get_session()
        first.transport.close.assert_called_once()
        next_session = pool.get_session()
        assert next_session is not session
        assert next_session.database == "pool_a"
        pool.put_back(next_session)


def test_reset_evicts_redirected_connection_that_rejects_use():
    primary = SessionConnection(Mock(), Mock(), 1, 1)
    redirected = SessionConnection(Mock(), Mock(), 2, 2)
    primary.client.executeUpdateStatementV2.side_effect = [
        use_response("pool_b"),
        use_response("pool_a"),
    ]
    redirected.client.executeUpdateStatementV2.return_value = TSExecuteStatementResp(
        status=TSStatus(code=500, message="Unknown database pool_a")
    )
    with patch.object(
        Session, "init_connection", side_effect=[primary, redirected]
    ), closing(table_pool("pool_a")) as pool:
        session = pool.get_session()
        session.execute_non_query_statement("USE pool_b")
        session.handle_redirection("t", TEndPoint("127.0.0.2", 6667))
        assert session.get_connection("t") is redirected
        pool.put_back(session)
        reused = pool.get_session()
        assert reused is session
        assert reused.database == "pool_a"
        assert reused.get_connection("t") is primary
        redirected.transport.close.assert_called_once()
        pool.put_back(reused)
