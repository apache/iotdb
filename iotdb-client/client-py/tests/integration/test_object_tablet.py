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

from os import environ

import numpy as np
import pytest

from iotdb.table_session import TableSession, TableSessionConfig
from iotdb.utils.BitMap import BitMap
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.NumpyTablet import NumpyTablet
from iotdb.utils.Tablet import ColumnType
from .iotdb_container import IoTDBContainer


@pytest.mark.skipif(
    environ.get("IOTDB_TEST_OBJECT") != "1",
    reason="Requires a server with OBJECT support",
)
def test_multi_device_object_tablet_with_null_bitmap():
    with IoTDBContainer("iotdb:dev") as db:
        session = TableSession(
            TableSessionConfig(
                node_urls=[f"{db.get_container_host_ip()}:{db.get_exposed_port(6667)}"],
                username=db.username,
                password=db.password,
                fetch_size=1,
            )
        )
        try:
            session.execute_non_query_statement("CREATE DATABASE db1")
            session.execute_non_query_statement("USE db1")
            session.execute_non_query_statement(
                "CREATE TABLE objects (device STRING TAG, metric INT32 FIELD, payload OBJECT FIELD)"
            )
            missing = BitMap(3)
            missing.mark(0)
            tablet = NumpyTablet(
                "objects",
                ["device", "metric", "payload"],
                [TSDataType.STRING, TSDataType.INT32, TSDataType.OBJECT],
                [
                    np.array(["b", "a", "b"]),
                    np.array([3, 1, 2]),
                    np.full(3, None, dtype=object),
                ],
                np.array([3, 1, 2]),
                bitmaps=[None, None, missing],
                column_types=[ColumnType.TAG, ColumnType.FIELD, ColumnType.FIELD],
            )
            first_payload = bytes(range(128))
            second_payload = b"other\x00\x00"
            tablet.add_value_object(0, 2, True, 0, first_payload)
            tablet.add_value_object(1, 2, True, 0, second_payload)
            session.insert(tablet)

            sql = "SELECT device, payload, READ_OBJECT(payload) AS body FROM objects ORDER BY time"
            with session.execute_query_statement(sql) as result:
                frame = result.todf()
                assert frame["device"].tolist() == ["a", "b", "b"]
                assert frame["payload"].iloc[:2].tolist() == [
                    "(Object) 128 B",
                    "(Object) 7 B",
                ]
                assert frame["payload"].isna().tolist() == [False, False, True]
                assert frame["body"].iloc[:2].tolist() == [
                    first_payload,
                    second_payload,
                ]
                assert frame["body"].isna().tolist() == [False, False, True]

            with session.execute_query_statement(sql) as result:
                fields = result.next().get_fields()
                assert fields[1].get_string_value() == "(Object) 128 B"
                assert fields[2].get_binary_value() == first_payload
        finally:
            session.close()
