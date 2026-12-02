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
import os
import struct
from enum import Enum

import numpy as np
import pandas as pd
import torch

from iotdb.ainode.core.exception import BadConfigValueException
from iotdb.tsfile.utils.tsblock_serde import deserialize


class TSDataType(Enum):
    BOOLEAN = 0
    INT32 = 1
    INT64 = 2
    FLOAT = 3
    DOUBLE = 4
    TEXT = 5

    # this method is implemented to avoid the issue reported by:
    # https://bugs.python.org/issue30545
    def __eq__(self, other) -> bool:
        return self.value == other.value

    def __hash__(self):
        return self.value

    def np_dtype(self):
        return {
            TSDataType.BOOLEAN: np.dtype(">?"),
            TSDataType.FLOAT: np.dtype(">f4"),
            TSDataType.DOUBLE: np.dtype(">f8"),
            TSDataType.INT32: np.dtype(">i4"),
            TSDataType.INT64: np.dtype(">i8"),
            TSDataType.TEXT: np.dtype("str"),
        }[self]


TIMESTAMP_STR = "Time"
START_INDEX = 2


# Full data deserialized from iotdb tsblock is composed of [timestampList, multiple valueList, None, length].
# We only get valueList currently.
def convert_tsblock_to_tensor(tsblock_data: bytes):
    _, columns, null_indicators, position_count = deserialize(tsblock_data)
    values = []
    for index, data in enumerate(columns):
        if not data.dtype.isnative:
            np_data = data.byteswap()
            data = np_data.view(np_data.dtype.newbyteorder("="))
        nulls = None if null_indicators is None else null_indicators[index]
        if nulls is not None and nulls.any() and data.dtype.kind in "biuf":
            expanded = np.full(
                position_count, np.nan, dtype=np.result_type(data, np.float32)
            )
            expanded[~nulls] = data[~nulls] if len(data) == position_count else data
            data = expanded
        values.append(data)
    # the size should be [batch_size, target_count, sequence_length]
    stacked = np.stack(values, axis=0)
    if os.environ.get("AINODE_INPUT_CODEC") == "numpy" and stacked.dtype.kind in "biuf":
        with np.errstate(over="ignore", invalid="ignore"):
            values = stacked.astype(np.float32, copy=False)
        return torch.from_numpy(values[None, ...])
    tensor_data = torch.from_numpy(stacked).unsqueeze(0).float()
    # data should be on CPU before passing to the inference request
    return tensor_data.to("cpu")


# Convert DataFrame to TsBlock in binary, input shouldn't contain time column.
# Maybe contain multiple value columns.
def convert_tensor_to_tsblock(data_tensor: torch.Tensor | np.ndarray):
    if os.environ.get("AINODE_RESULT_CODEC", "numpy") == "numpy" and (
        (
            type(data_tensor) is torch.Tensor
            and data_tensor.device.type == "cpu"
            and data_tensor.layout == torch.strided
            and not data_tensor.is_nested
            and not data_tensor.requires_grad
            and not data_tensor.is_neg()
            and data_tensor.ndim == 2
            and data_tensor.numel() > 0
            and data_tensor.dtype
            in (
                torch.bool,
                torch.int32,
                torch.int64,
                torch.float32,
                torch.float64,
            )
        )
        or (
            type(data_tensor) is np.ndarray
            and data_tensor.ndim == 2
            and data_tensor.size > 0
            and data_tensor.dtype.isnative
            and data_tensor.dtype
            in (
                np.bool_,
                np.int32,
                np.int64,
                np.float32,
                np.float64,
            )
        )
    ):
        array = np.asarray(data_tensor)
        types = {
            ("b", 1): (0, 0),
            ("i", 4): (1, 1),
            ("i", 8): (2, 2),
            ("f", 4): (3, 1),
            ("f", 8): (4, 2),
        }
        targets, length = array.shape
        type_id, encoding = types[(array.dtype.kind, array.dtype.itemsize)]
        parts = [
            targets.to_bytes(4, "big"),
            bytes([type_id]) * targets,
            length.to_bytes(4, "big"),
            b"\x02" + bytes([encoding]) * targets,
            b"\x00",
            bytes(length * 8),
        ]
        dtype = array.dtype.newbyteorder(">")
        for column in array:
            values = (
                column.view(np.uint8) != 0
                if type_id == TSDataType.BOOLEAN.value
                else column.astype(dtype, copy=False)
            )
            parts.extend((b"\x00", values.tobytes()))
        return b"".join(parts)
    if isinstance(data_tensor, torch.Tensor):
        if data_tensor.ndim < 2:
            data_tensor = data_tensor.reshape(1, -1)
        data_tensor = data_tensor.cpu()
    data_frame = pd.DataFrame(data_tensor).T
    position_count, value_column_size = data_frame.shape
    keys = data_frame.keys()

    binary = value_column_size.to_bytes(4, byteorder="big")

    for data_type in data_frame.dtypes:
        binary += _get_type_in_byte(data_type)

    # position count
    binary += position_count.to_bytes(4, byteorder="big")

    # column encoding
    binary += b"\x02"
    for data_type in data_frame.dtypes:
        binary += _get_encoder(data_type)

    # write columns, the column in index 0 must be timeColumn
    binary += bool.to_bytes(False, 1, byteorder="big")
    for i in range(position_count):
        value = 0
        v = struct.pack(">i", value)
        binary += v
        binary += v

    for i in range(value_column_size):
        # the value can't be null
        binary += bool.to_bytes(False, 1, byteorder="big")
        col = data_frame[keys[i]]
        for j in range(position_count):
            value = col[j]
            if value.dtype.byteorder != ">":
                value = value.byteswap()
            binary += value.tobytes()

    return binary


def _get_encoder(data_type: pd.Series):
    if data_type == "bool":
        return b"\x00"
    elif data_type == "int32" or data_type == "float32":
        return b"\x01"
    elif data_type == "int64" or data_type == "float64":
        return b"\x02"
    elif data_type == "texr":
        return b"\x03"


def _get_type_in_byte(data_type: pd.Series):
    if data_type == "bool":
        return b"\x00"
    elif data_type == "int32":
        return b"\x01"
    elif data_type == "int64":
        return b"\x02"
    elif data_type == "float32":
        return b"\x03"
    elif data_type == "float64":
        return b"\x04"
    elif data_type == "text":
        return b"\x05"
    else:
        raise BadConfigValueException(
            "data_type",
            data_type,
            "data_type should be in ['bool', 'int32', 'int64', 'float32', 'float64', 'text']",
        )


# General Methods
def get_data_type_byte_from_str(value):
    """
    Args:
        value (str): data type in ['bool', 'int32', 'int64', 'float32', 'float64', 'text']
    Returns:
        byte: corresponding data type in [b'\x00', b'\x01', b'\x02', b'\x03', b'\x04', b'\x05']
    """
    if value not in ["bool", "int32", "int64", "float32", "float64", "text"]:
        raise BadConfigValueException(
            "data_type",
            value,
            "data_type should be in ['bool', 'int32', 'int64', 'float32', 'float64', 'text']",
        )
    if value == "bool":
        return TSDataType.BOOLEAN.value
    elif value == "int32":
        return TSDataType.INT32.value
    elif value == "int64":
        return TSDataType.INT64.value
    elif value == "float32":
        return TSDataType.FLOAT.value
    elif value == "float64":
        return TSDataType.DOUBLE.value
    elif value == "text":
        return TSDataType.TEXT.value
