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

from iotdb.utils.Field import Field
from iotdb.utils.IoTDBConstants import TSDataType


@pytest.mark.parametrize(
    "data, expected",
    [
        (b"\x12", "0x12"),
        (b"\x00\x12", "0x0012"),
        (b"\x00\x00\x12", "0x000012"),
        (b"\x01\x02\x03\x04", "0x01020304"),
        (b"\x00", "0x00"),
        (b"\x00\x00", "0x0000"),
        (b"", "0x"),
        (b"\xab\xcd\x00", "0xabcd00"),
    ],
)
def test_blob_string_preserves_all_bytes(data, expected):
    field = Field(TSDataType.BLOB, data)

    formatted = field.get_string_value()
    assert formatted == expected
    assert str(field) == expected
    assert field.get_binary_value() == data
    assert bytes.fromhex(formatted[2:]) == data


@pytest.mark.parametrize(
    "precision, value",
    [
        ("ms", 1700000000123),
        ("us", 1700000000123456),
        ("ns", 1700000000123456789),
    ],
)
def test_copy_preserves_timestamp_precision_and_timezone(precision, value):
    original = Field(
        TSDataType.TIMESTAMP, value, timezone="Asia/Shanghai", precision=precision
    )
    expected = original.get_timestamp_value()

    copied = Field.copy(original)

    assert copied is not original
    assert copied.get_long_value() == value
    assert copied.get_timestamp_value() == expected
    assert copied.get_timestamp_value().tz == expected.tz
    assert copied.get_object_value(TSDataType.TIMESTAMP) == expected
    assert str(copied) == str(original)
