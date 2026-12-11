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

import struct
from copy import deepcopy

import numpy as np
from numpy import ndarray
from typing import List

from iotdb.tsfile.utils.date_utils import parse_date_to_int
from iotdb.utils.IoTDBConstants import (
    TSDataType,
    TS_TABLET_LENGTH_PREFIXED,
    TS_TABLET_NUMERIC_FIXED,
)
from iotdb.utils.BitMap import BitMap
from iotdb.utils.object_column import encode_object_cell
from iotdb.utils.Tablet import ColumnType


class NumpyTablet(object):
    def __init__(
        self,
        insert_target_name: str,
        column_names: List[str],
        data_types: List[TSDataType],
        values: List[ndarray],
        timestamps: ndarray,
        bitmaps: List[BitMap] = None,
        column_types: List[ColumnType] = None,
    ):
        """
        creating a numpy tablet for insertion
          for example using tree-model, considering device: root.sg1.d1
            timestamps,     m1,    m2,     m3
                     1,  125.3,  True,  text1
                     2,  111.6, False,  text2
                     3,  688.6,  True,  text3
          for example using table-model, considering table: table1
            timestamps,    id1,  attr1,    m1
                     1,  id:1,  attr:1,   1.0
                     2,  id:1,  attr:1,   2.0
                     3,  id:2,  attr:2,   3.0
        Notice: The tablet will be sorted at the initialization by timestamps
        :param insert_target_name: Str, DeviceId if using tree model or TableName when using table model.
        :param column_names: Str List, names of columns
        :param data_types: TSDataType List, specify value types for columns
        :param values: ndarray List, one ndarray contains the value of one column
            For BLOB columns, use np.array(blobs, dtype=object) on the original
            Python bytes to preserve trailing zeros. Fixed-width byte arrays
            treat trailing zeros as padding.
            Use object dtype for pre-encoded OBJECT cells to preserve all bytes.
        :param timestamps: ndarray, contains the timestamps
        :param bitmaps: BitMap list, one bitmap records the position of none value in a column
        :param column_types: ColumnType List, marking the type of each column, can be none for tree-view interfaces.
        """
        if len(values) > 0 and len(values[0]) != len(timestamps):
            raise RuntimeError(
                "Input error! len(timestamps) does not equal to len(values[0])!"
            )
        if len(values) != len(data_types):
            raise RuntimeError(
                "Input error! len(values) does not equal to len(data_types)!"
            )

        values = list(values)
        timestamps_sorted = self.check_sorted(timestamps)
        if not timestamps_sorted:
            index = timestamps.argsort()
            timestamps = timestamps[index]
            for i in range(len(values)):
                values[i] = values[i][index]
            if bitmaps is not None:
                bitmaps = [self._sort_bitmap(bitmap, index) for bitmap in bitmaps]
        elif bitmaps is not None and TSDataType.OBJECT in data_types:
            bitmaps = [
                deepcopy(bitmap) if data_type == TSDataType.OBJECT else bitmap
                for data_type, bitmap in zip(data_types, bitmaps)
            ]

        if timestamps.dtype != TSDataType.INT64.np_dtype():
            timestamps = timestamps.astype(TSDataType.INT64.np_dtype())
        for i, data_type in enumerate(data_types):
            column = values[i]
            dtype = data_type.np_dtype()
            if (
                data_type == TSDataType.BLOB
                and column.dtype.kind in "OV"
                and column.dtype.names is None
            ):
                values[i] = self._copy_blob_column(column)
            elif column.dtype != dtype or (
                data_type == TSDataType.OBJECT and timestamps_sorted
            ):
                values[i] = column.astype(dtype)

        self.__values = values
        self.__timestamps = timestamps
        self.__insert_target_name = insert_target_name
        self.__measurements = column_names
        self.__data_types = data_types
        self.__row_number = len(timestamps)
        self.__column_number = len(column_names)
        self.bitmaps = bitmaps
        if column_types is None:
            self.__column_types = ColumnType.n_copy(
                ColumnType.FIELD, self.__column_number
            )
        else:
            self.__column_types = column_types

    def add_value_object(
        self,
        row_index: int,
        column_index: int,
        is_eof: bool,
        offset: int,
        content: bytes,
    ):
        """
        Same semantics as Tablet.add_value_object; NumpyTablet stores one ndarray per column.
        """
        if row_index < 0 or row_index >= self.__row_number:
            raise IndexError("row_index out of range")
        if column_index < 0 or column_index >= self.__column_number:
            raise IndexError("column_index out of range")
        if self.__data_types[column_index] != TSDataType.OBJECT:
            raise TypeError(
                "add_value_object requires TSDataType.OBJECT column, got %s"
                % self.__data_types[column_index]
            )
        self.__values[column_index][row_index] = encode_object_cell(
            is_eof, offset, content
        )
        if self.bitmaps is not None and self.bitmaps[column_index] is not None:
            self.bitmaps[column_index].unmark(row_index)

    @staticmethod
    def _copy_blob_column(column):
        # Object dtype preserves the length of each BLOB, including trailing zeros.
        result = column.astype(object)
        for row, cell in enumerate(result):
            if isinstance(cell, bytes):
                continue
            if cell is None:
                # Preserve the payload of NumPy's bytes cast for bitmap-marked nulls.
                result[row] = b"None"
            elif isinstance(cell, (bytearray, memoryview)):
                result[row] = bytes(cell)
            else:
                # Keep NumPy's scalar conversion and rejection of nested sequences.
                result[row] = result[row : row + 1].astype(np.bytes_)[0]
        return result

    @staticmethod
    def _sort_bitmap(bitmap, index):
        if bitmap is None:
            return None
        sorted_bitmap = BitMap(bitmap.get_size())
        if not bitmap.is_all_unmarked():
            packed = np.asarray(bitmap.bits, dtype=np.uint8)
            # BitMap stores the first row in the low bit of each byte.
            rows = np.unpackbits(packed).reshape(-1, 8)[:, ::-1]
            sorted_rows = np.zeros(rows.size, dtype=np.uint8)
            sorted_rows[: len(index)] = rows.flat[index]
            sorted_bytes = np.packbits(sorted_rows.reshape(-1, 8)[:, ::-1])
            sorted_bitmap.bits = sorted_bytes.tolist()
        return sorted_bitmap

    @staticmethod
    def check_sorted(timestamps):
        for i in range(1, len(timestamps)):
            if timestamps[i] < timestamps[i - 1]:
                return False
        return True

    def get_measurements(self):
        return self.__measurements

    def get_data_types(self):
        return self.__data_types

    def get_column_categories(self):
        return self.__column_types

    def get_row_number(self):
        return self.__row_number

    def get_insert_target_name(self):
        return self.__insert_target_name

    def get_timestamps(self):
        return self.__timestamps

    def get_values(self):
        return self.__values

    def get_binary_timestamps(self):
        return self.__timestamps.tobytes()

    def get_binary_values(self):
        bs_len = 0
        bs_list = []
        for column_index, (data_type, value) in enumerate(
            zip(self.__data_types, self.__values)
        ):
            if data_type in TS_TABLET_NUMERIC_FIXED:
                bs = value.tobytes()
            elif data_type in TS_TABLET_LENGTH_PREFIXED:
                format_str_list = [">"]
                values_tobe_packed = []
                for row_index, cell in enumerate(value):
                    if data_type == TSDataType.OBJECT:
                        if isinstance(cell, (bytes, bytearray)):
                            value_bytes = bytes(cell)
                        elif (
                            cell is None
                            and self.bitmaps is not None
                            and self.bitmaps[column_index] is not None
                            and self.bitmaps[column_index].is_marked(row_index)
                        ):
                            value_bytes = b""
                        else:
                            raise TypeError(
                                "OBJECT column must be bytes or a marked null"
                            )
                    elif isinstance(cell, str):
                        value_bytes = bytes(cell, "utf-8")
                    else:
                        value_bytes = cell
                    format_str_list.append("i")
                    format_str_list.append(str(len(value_bytes)))
                    format_str_list.append("s")
                    values_tobe_packed.append(len(value_bytes))
                    values_tobe_packed.append(value_bytes)
                format_str = "".join(format_str_list)
                bs = struct.pack(format_str, *values_tobe_packed)
            elif data_type == TSDataType.DATE:
                bs = (
                    np.vectorize(parse_date_to_int)(value)
                    .astype(np.dtype(">i4"))
                    .tobytes()
                )
            else:
                raise RuntimeError("Unsupported data type:" + str(data_type))
            bs_list.append(bs)
            bs_len += len(bs)

        if self.bitmaps is not None:
            format_str_list = [">"]
            values_tobe_packed = []
            for i in range(self.__column_number):
                format_str_list.append("?")
                if self.bitmaps[i] is None or self.bitmaps[i].is_all_unmarked():
                    values_tobe_packed.append(False)
                else:
                    values_tobe_packed.append(True)
                    format_str_list.append(str(self.__row_number // 8 + 1))
                    format_str_list.append("c")
                    for j in range(self.__row_number // 8 + 1):
                        values_tobe_packed.append(bytes([self.bitmaps[i].bits[j]]))
            format_str = "".join(format_str_list)
            bs = struct.pack(format_str, *values_tobe_packed)
            bs_list.append(bs)
            bs_len += len(bs)
        ret = memoryview(bytearray(bs_len))
        offset = 0
        for bs in bs_list:
            _l = len(bs)
            ret[offset : offset + _l] = bs
            offset += _l
        return bytes(ret)

    def mark_none_value(self, column, row):
        if self.bitmaps is None:
            self.bitmaps = []
            for i in range(self.__column_number):
                self.bitmaps.append(None)
        if self.bitmaps[column] is None:
            self.bitmaps[column] = BitMap(self.__row_number)
        self.bitmaps[column].mark(row)
