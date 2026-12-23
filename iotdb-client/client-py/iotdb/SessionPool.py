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
import logging
import multiprocessing
import time
from contextlib import suppress
from queue import Queue
from threading import Lock

from tzlocal import get_localzone_name

from iotdb.Session import Session, _same_database
from iotdb.utils.exception import StatementExecutionException

DEFAULT_MULTIPIE = 5
DEFAULT_FETCH_SIZE = 5000
DEFAULT_MAX_RETRY = 3
DEFAULT_TIME_ZONE = get_localzone_name()
SQL_DIALECT = "tree"
logger = logging.getLogger("IoTDB")


class PoolConfig(object):
    def __init__(
        self,
        host: str = None,
        port: str = None,
        user_name: str = None,
        password: str = None,
        node_urls: list = None,
        fetch_size: int = DEFAULT_FETCH_SIZE,
        time_zone: str = DEFAULT_TIME_ZONE,
        max_retry: int = DEFAULT_MAX_RETRY,
        enable_compression: bool = False,
        enable_redirection: bool = True,
        use_ssl: bool = False,
        ca_certs: str = None,
        connection_timeout_in_ms: int = None,
        client_cert: str = None,
        client_key: str = None,
    ):
        self.host = host
        self.port = port
        if node_urls is None:
            if host is None or port is None:
                raise ValueError(
                    "(host,port) and node_urls cannot be None at the same time."
                )
            node_urls = []
        self.node_urls = node_urls
        self.user_name = user_name
        self.password = password
        self.fetch_size = fetch_size
        self.time_zone = time_zone
        self.max_retry = max_retry
        self.enable_compression = enable_compression
        self.enable_redirection = enable_redirection
        self.use_ssl = use_ssl
        self.ca_certs = ca_certs
        self.client_cert = client_cert
        self.client_key = client_key
        self.connection_timeout_in_ms = connection_timeout_in_ms


class SessionPool(object):
    def __init__(
        self, pool_config: PoolConfig, max_pool_size: int, wait_timeout_in_ms: int
    ):
        self.__pool_config = pool_config
        self.__max_pool_size = max_pool_size
        self.__wait_timeout_in_ms = wait_timeout_in_ms / 1000
        self.__pool_size = 0
        self.__queue = Queue(max_pool_size)
        self.__lock = Lock()
        self.__closed = False
        self.sql_dialect = SQL_DIALECT
        self.database = None

    def __construct_session(self) -> Session:
        if len(self.__pool_config.node_urls) > 0:
            session = Session.init_from_node_urls(
                self.__pool_config.node_urls,
                self.__pool_config.user_name,
                self.__pool_config.password,
                self.__pool_config.fetch_size,
                self.__pool_config.time_zone,
                enable_redirection=self.__pool_config.enable_redirection,
                use_ssl=self.__pool_config.use_ssl,
                ca_certs=self.__pool_config.ca_certs,
                client_cert=self.__pool_config.client_cert,
                client_key=self.__pool_config.client_key,
                connection_timeout_in_ms=self.__pool_config.connection_timeout_in_ms,
            )
            session.sql_dialect = self.sql_dialect
            session.database = self.database

        else:
            session = Session(
                self.__pool_config.host,
                self.__pool_config.port,
                self.__pool_config.user_name,
                self.__pool_config.password,
                self.__pool_config.fetch_size,
                self.__pool_config.time_zone,
                enable_redirection=self.__pool_config.enable_redirection,
                use_ssl=self.__pool_config.use_ssl,
                ca_certs=self.__pool_config.ca_certs,
                client_cert=self.__pool_config.client_cert,
                client_key=self.__pool_config.client_key,
                connection_timeout_in_ms=self.__pool_config.connection_timeout_in_ms,
            )
            session.sql_dialect = self.sql_dialect
            session.database = self.database

        session.open(self.__pool_config.enable_compression)
        return session

    def get_session(self) -> Session:
        start = time.time()
        while True:
            with self.__lock:
                if self.__closed:
                    raise ConnectionError("SessionPool has already been closed.")
                if not self.__queue.empty():
                    return self.__queue.get(block=False)
                if self.__pool_size < self.__max_pool_size:
                    self.__pool_size += 1
                    break
                if time.time() - start > self.__wait_timeout_in_ms:
                    raise TimeoutError(
                        "Wait to get session timeout in SessionPool, current pool size: {0}".format(
                            self.__max_pool_size
                        )
                    )
            time.sleep(1)

        try:
            return self.__construct_session()
        except Exception:
            with self.__lock:
                self.__pool_size -= 1
            raise

    def __discard_session(self, session):
        with suppress(Exception):
            session.close()
        with self.__lock:
            self.__pool_size -= 1

    def put_back(self, session: Session):

        if self.__closed:
            raise ConnectionError(
                "SessionPool has already been closed, please close the session manually."
            )

        if not session.is_open():
            self.__discard_session(session)
            return

        try:
            # Switching dialects clears the active database on the server.
            if session.sql_dialect != self.sql_dialect:
                session.execute_non_query_statement(
                    f"SET SQL_DIALECT={self.sql_dialect}"
                )
            if (
                self.sql_dialect == "table"
                and self.database is not None
                and not _same_database(session.database, self.database)
            ):
                database = self.database.replace('"', '""')
                session.execute_non_query_statement(f'USE "{database}"')
        except StatementExecutionException as e:
            self.__discard_session(session)
            logger.warning(
                "Discarded session after failing to restore pool settings: %s", e
            )
            return
        except Exception:
            self.__discard_session(session)
            raise

        # The pool may have closed while the reset RPCs were in flight.
        with self.__lock:
            if not self.__closed:
                self.__queue.put_nowait(session)
                return
        self.__discard_session(session)

    def close(self):

        with self.__lock:
            self.__closed = True
            while not self.__queue.empty():
                session = self.__queue.get(block=False)
                session.close()
                self.__pool_size -= 1
        logger.info("SessionPool has been closed successfully.")


def create_session_pool(
    pool_config: PoolConfig, max_pool_size: int, wait_timeout_in_ms: int
) -> SessionPool:
    if max_pool_size <= 0:
        max_pool_size = multiprocessing.cpu_count() * DEFAULT_MULTIPIE
    return SessionPool(pool_config, max_pool_size, wait_timeout_in_ms)
