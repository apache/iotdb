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

from unittest.mock import Mock, call

import pytest

from iotdb.dbapi.Cursor import Cursor
from iotdb.dbapi.Exceptions import DatabaseError


@pytest.mark.parametrize("failure", [0, 1, 2, None])
def test_executemany_stops_at_failed_write(failure):
    session = Mock()
    error = RuntimeError("injected session failure")
    session.execute_statement.side_effect = [
        error if i == failure else None for i in range(3)
    ]
    cursor = Cursor(Mock(is_close=False), session, False)
    sql = "INSERT INTO root.demo.d(time,s) VALUES (%s,1)"
    parameters = [(1,), (2,), (3,)]

    if failure is None:
        cursor.executemany(sql, parameters)
        assert cursor.rowcount == 0
        attempted = parameters
    else:
        with pytest.raises(DatabaseError) as exc:
            cursor.executemany(sql, parameters)
        assert exc.value.__cause__ is error
        assert cursor.rowcount == -1
        attempted = parameters[: failure + 1]

    assert session.execute_statement.call_args_list == [call(sql % p) for p in attempted]
