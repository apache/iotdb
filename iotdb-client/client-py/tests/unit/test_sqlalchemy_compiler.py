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

import pytest
from sqlalchemy import BigInteger, Column, Float, MetaData, Table, func, select
from sqlalchemy.exc import CompileError

from iotdb.sqlalchemy.IoTDBDialect import IoTDBDialect


@pytest.fixture
def device():
    return Table(
        "device",
        MetaData(),
        Column("Time", BigInteger, primary_key=True),
        Column("temperature", Float),
        schema="root.factory",
    )


def compile_query(statement):
    return str(
        statement.compile(
            dialect=IoTDBDialect(), compile_kwargs={"literal_binds": True}
        )
    )


def test_select_measurement(device):
    sql = compile_query(select(device.c.temperature))
    assert " ".join(sql.split()) == "SELECT temperature FROM root.factory.device"


def test_select_time_with_order_and_limit(device):
    sql = compile_query(
        select(device.c.Time, device.c.temperature)
        .where(device.c.temperature > 1)
        .order_by(device.c.Time.desc())
        .limit(5)
    )
    # The DB-API cursor consumes the two Time markers as separate lines.
    lines = [line.strip() for line in sql.splitlines()]
    assert lines[1:3] == ["FROM Time Index 0", "FROM Time Name Time"]
    assert " ".join((lines[0], *lines[3:])) == (
        "SELECT temperature FROM root.factory.device "
        "WHERE temperature > 1 ORDER BY Time DESC LIMIT 5"
    )


def test_select_aggregates(device):
    sql = compile_query(
        select(
            func.min(device.c.temperature).label("low"),
            func.max(device.c.temperature).label("high"),
        )
    )
    assert " ".join(sql.split()) == (
        "SELECT min_value(temperature) AS low, max_value(temperature) AS high "
        "FROM root.factory.device"
    )


def test_reject_unsupported_group_by(device):
    statement = select(device.c.Time, func.sum(device.c.temperature)).group_by(
        device.c.Time
    )
    with pytest.raises(CompileError, match="GROUP BY"):
        compile_query(statement)


def test_select_time_alias_after_measurement(device):
    sql = compile_query(select(device.c.temperature, device.c.Time.label("ts")))
    assert [line.strip() for line in sql.splitlines()] == [
        "SELECT temperature",
        "FROM Time Index 1",
        "FROM Time Name ts",
        "FROM root.factory.device",
    ]


def test_reject_ambiguous_time_marker(device):
    with pytest.raises(CompileError, match="Time aliases"):
        compile_query(select(device.c.Time.label("recorded at"), device.c.temperature))


def test_time_only_projection_requires_a_measurement(device):
    with pytest.raises(CompileError, match="measurement"):
        compile_query(select(device.c.Time))


def test_compound_select_without_grouping(device):
    statement = select(device.c.temperature)
    sql = compile_query(statement.union_all(statement))
    assert " ".join(sql.split()) == (
        "SELECT temperature FROM root.factory.device UNION ALL "
        "SELECT temperature FROM root.factory.device"
    )
