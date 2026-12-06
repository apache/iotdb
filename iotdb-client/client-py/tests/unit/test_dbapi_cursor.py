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

from iotdb.dbapi.Cursor import Cursor


@pytest.mark.parametrize("prior_query", [False, True])
def test_executemany_empty_batch(prior_query):
    session = Mock()
    cursor = Cursor(Mock(is_close=False), session, False)
    if prior_query:
        data = session.execute_statement.return_value.todf.return_value
        data.columns.tolist.return_value = ["s"]
        data.values.tolist.return_value = [[1]]
        cursor.execute("SELECT s FROM root.test.d")
        assert cursor.rowcount == 1
        session.execute_statement.reset_mock()

    assert cursor.executemany("INSERT INTO root.test.d(time,s) VALUES (%s,%s)", []) is None
    session.execute_statement.assert_not_called()
    assert cursor.rowcount == 0
    assert cursor.description is None
    assert cursor.fetchall() == []
