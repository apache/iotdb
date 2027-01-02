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

# for package
import logging
from collections import deque
from typing import Optional

import numpy as np
import pandas as pd
from iotdb.thrift.rpc.IClientRPCService import TSCloseOperationReq, TSFetchResultsReq
from iotdb.tsfile.utils.date_utils import parse_int_to_date
from iotdb.tsfile.utils.tsblock_serde import deserialize
from iotdb.utils.exception import IoTDBConnectionException
from iotdb.utils.Field import VariantValue, _format_object_string
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.rpc_utils import convert_to_timestamp, verify_success
from thrift.transport import TTransport

logger = logging.getLogger("IoTDB")
TIMESTAMP_STR = "Time"


class IoTDBRpcDataSet(object):

    def __init__(
        self,
        sql,
        column_name_list,
        column_type_list,
        ignore_timestamp,
        more_data,
        query_id,
        client,
        statement_id,
        session_id,
        query_result,
        fetch_size,
        time_out,
        zone_id,
        time_precision,
        column_index_2_tsblock_column_index_list,
    ):
        self.__statement_id = statement_id
        self.__session_id = session_id
        self.ignore_timestamp = ignore_timestamp
        self.__sql = sql
        self.__query_id = query_id
        self.__client = client
        self.__fetch_size = fetch_size
        self.column_size = len(column_name_list)
        self.__time_out = time_out
        self.__more_data = more_data

        self.__column_name_list = []
        self.__column_type_list = []
        self.column_ordinal_dict = {}
        self.column_name_2_tsblock_column_index_dict = {}
        column_start_index = 1

        start_index_for_column_index_2_tsblock_column_index_list = 0
        if not ignore_timestamp:
            self.__column_name_list.append(TIMESTAMP_STR)
            self.__column_type_list.append(TSDataType.INT64)
            self.column_name_2_tsblock_column_index_dict[TIMESTAMP_STR] = -1
            self.column_ordinal_dict[TIMESTAMP_STR] = 1
            if column_index_2_tsblock_column_index_list is not None:
                column_index_2_tsblock_column_index_list.insert(0, -1)
                start_index_for_column_index_2_tsblock_column_index_list = 1
            column_start_index += 1

        if column_index_2_tsblock_column_index_list is None:
            column_index_2_tsblock_column_index_list = []
            if not ignore_timestamp:
                start_index_for_column_index_2_tsblock_column_index_list = 1
                column_index_2_tsblock_column_index_list.append(-1)
            for i in range(len(column_name_list)):
                column_index_2_tsblock_column_index_list.append(i)
        ts_block_column_size = (
            max(column_index_2_tsblock_column_index_list, default=0) + 1
        )
        self.__data_type_for_tsblock_column = [None] * ts_block_column_size
        for i in range(len(column_name_list)):
            name = column_name_list[i]
            column_type = TSDataType[column_type_list[i]]
            self.__column_name_list.append(name)
            self.__column_type_list.append(column_type)
            tsblock_column_index = column_index_2_tsblock_column_index_list[
                start_index_for_column_index_2_tsblock_column_index_list + i
            ]
            if tsblock_column_index != -1:
                self.__data_type_for_tsblock_column[tsblock_column_index] = column_type
            if name not in self.column_name_2_tsblock_column_index_dict:
                self.column_ordinal_dict[name] = i + column_start_index
                self.column_name_2_tsblock_column_index_dict[name] = (
                    tsblock_column_index
                )

        self.__column_index_2_tsblock_column_index_list = (
            column_index_2_tsblock_column_index_list
        )
        self.__query_result = query_result
        self.__query_result_index = 0
        self.__is_closed = False
        self.__empty_resultSet = False
        self.has_cached_data_frame = False
        self.data_frame = None
        self.__zone_id = zone_id
        self.__time_precision = time_precision
        self.__df_buffer = None  # Buffer for streaming DataFrames
        self.__current_block = None
        self.__row_buffer = deque()

    def close(self):
        if self.__is_closed:
            return
        self.__df_buffer = None  # Clean up streaming DataFrame buffer
        self.__current_block = None
        self.__row_buffer.clear()
        if self.__client is not None:
            try:
                status = self.__client.closeOperation(
                    TSCloseOperationReq(
                        self.__session_id, self.__query_id, self.__statement_id
                    )
                )
                logger.debug(
                    "close session {}, message: {}".format(
                        self.__session_id, status.message
                    )
                )
            except TTransport.TException as e:
                raise IoTDBConnectionException(
                    "close session {} failed because: ".format(self.__session_id), e
                )

            self.__is_closed = True
            self.__client = None

    def next(self):
        # has_next() can be followed by either a row or a DataFrame read.
        # Keep the decoded columns until the caller chooses how to consume them.
        while self.__current_block is None:
            if not self._has_next_result_set():
                return False
            block = self._read_block()
            _, _, _, row_count = block
            if row_count > 0:
                self.__current_block = block
        return True

    def _read_block(self):
        block = deserialize(memoryview(self.__query_result[self.__query_result_index]))
        self.__query_result[self.__query_result_index] = None
        self.__query_result_index += 1
        return block

    def _pop_row(self):
        if not self.__row_buffer and not self._fill_row_buffer():
            return None
        row = self.__row_buffer.popleft()
        if not self.__row_buffer:
            self.__current_block = None
        return row

    def _pop_rows(self, max_rows=None):
        rows = []
        while max_rows is None or len(rows) < max_rows:
            if not self.__row_buffer and not self._fill_row_buffer():
                break
            if max_rows is None or len(self.__row_buffer) <= max_rows - len(rows):
                rows.extend(self.__row_buffer)
                self.__row_buffer.clear()
                self.__current_block = None
            else:
                remaining = max_rows - len(rows)
                rows.extend(self.__row_buffer.popleft() for _ in range(remaining))
        return rows

    def _fill_row_buffer(self):
        if not self.next():
            return False
        time_array, column_arrays, null_indicators, row_count = self.__current_block
        columns = []
        if not self.ignore_timestamp:
            columns.append(iter(time_array.tolist()))
        for location in self.__column_index_2_tsblock_column_index_list:
            if location < 0:
                continue
            columns.append(
                self._column_values(
                    column_arrays[location],
                    null_indicators[location],
                    row_count,
                    self.__data_type_for_tsblock_column[location],
                )
            )
        self.__row_buffer.extend(
            zip(*columns) if columns else (tuple() for _ in range(row_count))
        )
        return True

    def _variant_to_python(self, value):
        if value is None:
            return None
        if not isinstance(value, VariantValue):
            raise RuntimeError("Invalid VARIANT value")
        return value.to_python(self.__zone_id, self.__time_precision)

    @staticmethod
    def _column_values(values, nulls, row_count, data_type):
        source = values.tolist() if hasattr(values, "tolist") else list(values)
        if data_type == TSDataType.VARIANT:
            return iter(source)

        if nulls is None:
            return iter(source)
        if data_type == TSDataType.BOOLEAN and len(source) == row_count:
            return (
                None if nulls[index] else value for index, value in enumerate(source)
            )
        source_values = iter(source)
        return (None if is_null else next(source_values) for is_null in nulls)

    def construct_one_data_frame(self):
        if self.has_cached_data_frame or self.__query_result is None:
            return
        result = {}
        has_pd_series = []
        for i in range(len(self.__column_index_2_tsblock_column_index_list)):
            result[i] = []
            has_pd_series.append(False)
        total_length = 0
        while self.__query_result_index < len(self.__query_result):
            time_array, column_arrays, null_indicators, array_length = deserialize(
                memoryview(self.__query_result[self.__query_result_index])
            )
            self.__query_result[self.__query_result_index] = None
            self.__query_result_index += 1
            if self.ignore_timestamp is None or self.ignore_timestamp is False:
                result[0].append(time_array)
            total_length += array_length
            for i, location in enumerate(
                self.__column_index_2_tsblock_column_index_list
            ):
                if location < 0:
                    continue
                data_type = self.__data_type_for_tsblock_column[location]

                column_array = column_arrays[location]
                null_indicator = null_indicators[location]
                if data_type == TSDataType.VARIANT:
                    column_array = np.array(
                        [self._variant_to_python(value) for value in column_array],
                        dtype=object,
                    )
                elif data_type == TSDataType.OBJECT:
                    column_array = np.array(
                        [_format_object_string(value) for value in column_array],
                        dtype=object,
                    )
                if len(column_array) < array_length or (
                    data_type == 0 and null_indicator is not None
                ):
                    tmp_array = np.full(array_length, None, dtype=object)
                    if null_indicator is not None:
                        indexes = [not v for v in null_indicator]
                        if data_type == 0:
                            tmp_array[indexes] = column_array[indexes]
                        elif len(column_array) != 0:
                            tmp_array[indexes] = column_array

                    # INT32, DATE
                    if data_type == 1 or data_type == 9:
                        tmp_array = pd.Series(tmp_array, dtype="Int32")
                        has_pd_series[i] = True
                    # INT64, TIMESTAMP
                    elif data_type == 2 or data_type == 8:
                        tmp_array = pd.Series(tmp_array, dtype="Int64")
                        has_pd_series[i] = True
                    # BOOLEAN
                    elif data_type == 0:
                        tmp_array = pd.Series(tmp_array, dtype="boolean")
                        has_pd_series[i] = True
                    # FLOAT, DOUBLE
                    elif data_type == 3 or data_type == 4:
                        tmp_array = pd.Series(tmp_array)
                        has_pd_series[i] = True
                    column_array = tmp_array

                result[i].append(column_array)
        for k, v in result.items():
            if v is None or len(v) < 1 or v[0] is None:
                result[k] = []
            elif not has_pd_series[k]:
                res = np.empty(total_length, dtype=v[0].dtype)
                np.concatenate(v, axis=0, out=res)
                result[k] = res
            else:
                v = [x if isinstance(x, pd.Series) else pd.Series(x) for x in v]
                result[k] = pd.concat(v, ignore_index=True)

        self.__query_result = None
        self.data_frame = pd.DataFrame(result, dtype=object)
        self.data_frame.columns = self.__column_name_list
        if not self.data_frame.empty:
            self.has_cached_data_frame = True

    def has_cached_result(self):
        return self.__current_block is not None or self.has_cached_data_frame

    def _has_next_result_set(self):
        if self.__current_block is not None:
            return True
        while self.__query_result is None or self.__query_result_index >= len(
            self.__query_result
        ):
            if (
                self.__empty_resultSet
                or not self.__more_data
                or not self.fetch_results()
            ):
                return False
        return True

    def _has_buffered_data(self) -> bool:
        """
        Check if there is buffered data for streaming DataFrame interface.
        :return: True if there is buffered data, False otherwise
        """
        return self.__df_buffer is not None and len(self.__df_buffer) > 0

    def _row_offset(self):
        if not self.__row_buffer:
            return 0
        _, _, _, row_count = self.__current_block
        return row_count - len(self.__row_buffer)

    def next_dataframe(self) -> Optional[pd.DataFrame]:
        """
        Get the next DataFrame from the result set with exactly fetch_size rows.
        The last DataFrame may have fewer rows.
        :return: the next DataFrame with fetch_size rows, or None if no more data
        """
        # Accumulate data until we have at least fetch_size rows or no more data
        while True:
            buffer_len = 0 if self.__df_buffer is None else len(self.__df_buffer)
            if buffer_len >= self.__fetch_size:
                # We have enough rows, return a chunk
                break
            if not self.next():
                break
            # Process and accumulate
            start = self._row_offset()
            result = self._process_buffer()
            new_df = self._build_dataframe(result, start)
            if self.__df_buffer is None:
                self.__df_buffer = new_df
            else:
                self.__df_buffer = pd.concat(
                    [self.__df_buffer, new_df], ignore_index=True
                )

        if self.__df_buffer is None or len(self.__df_buffer) == 0:
            return None

        if len(self.__df_buffer) <= self.__fetch_size:
            # Return all remaining rows
            result_df = self.__df_buffer
            self.__df_buffer = None
            return result_df
        else:
            # Slice off fetch_size rows
            result_df = self.__df_buffer.iloc[: self.__fetch_size].reset_index(
                drop=True
            )
            self.__df_buffer = self.__df_buffer.iloc[self.__fetch_size :].reset_index(
                drop=True
            )
            return result_df

    def result_set_to_pandas(self):
        start = self._row_offset()
        result = {}
        for i in range(len(self.__column_index_2_tsblock_column_index_list)):
            result[i] = []
        while self._has_next_result_set():
            batch_result = self._process_buffer()
            for k, v in batch_result.items():
                result[k].extend(v)

        return self._build_dataframe(result, start)

    def _process_buffer(self):
        result = {}
        for i in range(len(self.__column_index_2_tsblock_column_index_list)):
            result[i] = []

        self.__row_buffer.clear()
        while self.__current_block is not None or (
            self.__query_result is not None
            and self.__query_result_index < len(self.__query_result)
        ):
            block = self.__current_block or self._read_block()
            self.__current_block = None
            time_array, column_arrays, null_indicators, array_length = block
            if array_length == 0:
                continue
            if self.ignore_timestamp is None or self.ignore_timestamp is False:
                if time_array.dtype.byteorder == ">" and len(time_array) > 0:
                    time_array = time_array.byteswap().view(
                        time_array.dtype.newbyteorder("<")
                    )
                result[0].append(time_array)

            for i, location in enumerate(
                self.__column_index_2_tsblock_column_index_list
            ):
                if location < 0:
                    continue
                data_type = self.__data_type_for_tsblock_column[location]
                column_array = column_arrays[location]
                # VARIANT stores a per-row logical type and is exposed as Python objects.
                if data_type == TSDataType.VARIANT:
                    data_array = np.array(
                        [self._variant_to_python(value) for value in column_array],
                        dtype=object,
                    )
                elif data_type == TSDataType.OBJECT:
                    data_array = np.array(
                        [_format_object_string(value) for value in column_array],
                        dtype=object,
                    )
                # BOOLEAN, INT32, INT64, FLOAT, DOUBLE, BLOB
                elif data_type in (0, 1, 2, 3, 4, 10):
                    data_array = column_array
                    if (
                        data_type != 10
                        and len(data_array) > 0
                        and data_array.dtype.byteorder == ">"
                    ):
                        data_array = data_array.byteswap().view(
                            data_array.dtype.newbyteorder("<")
                        )
                # TEXT, STRING
                elif data_type in (5, 11):
                    # NumPy's fixed-width Unicode dtype treats trailing NULs as padding.
                    data_array = np.array(
                        [x.decode("utf-8") for x in column_array], dtype=object
                    )
                # TIMESTAMP
                elif data_type == 8:
                    data_array = pd.Series(
                        [
                            convert_to_timestamp(
                                x, self.__time_precision, self.__zone_id
                            )
                            for x in column_array
                        ],
                        dtype=object,
                    )
                # DATE
                elif data_type == 9:
                    data_array = pd.Series(column_array).apply(parse_int_to_date)
                else:
                    raise RuntimeError("unsupported data type {}.".format(data_type))

                null_indicator = null_indicators[location]
                if len(data_array) < array_length or (
                    data_type == 0 and null_indicator is not None
                ):
                    tmp_array = []
                    # BOOLEAN, INT32, INT64
                    if data_type == 0 or data_type == 1 or data_type == 2:
                        tmp_array = np.full(array_length, pd.NA, dtype=object)
                    # FLOAT, DOUBLE
                    elif data_type == 3 or data_type == 4:
                        tmp_array = np.full(
                            array_length, np.nan, dtype=data_type.np_dtype()
                        )
                    # TEXT, STRING, BLOB, OBJECT, VARIANT, DATE, TIMESTAMP
                    elif (
                        data_type == 5
                        or data_type == 11
                        or data_type == 10
                        or data_type == 12
                        or data_type == 13
                        or data_type == 9
                        or data_type == 8
                    ):
                        tmp_array = np.full(array_length, None, dtype=object)

                    if null_indicator is not None:
                        indexes = [not v for v in null_indicator]
                        if data_type == 0:
                            tmp_array[indexes] = data_array[indexes]
                        elif len(data_array) != 0:
                            tmp_array[indexes] = data_array

                    if data_type == 1:
                        tmp_array = pd.Series(tmp_array).astype("Int32")
                    elif data_type == 2:
                        tmp_array = pd.Series(tmp_array).astype("Int64")
                    elif data_type == 0:
                        tmp_array = pd.Series(tmp_array).astype("boolean")

                    data_array = tmp_array

                result[i].append(data_array)

        return result

    def _build_dataframe(self, result, start):
        for k, v in result.items():
            if v is None or len(v) < 1 or v[0] is None:
                result[k] = []
            elif v[0].dtype == "Int32":
                v = [x if isinstance(x, pd.Series) else pd.Series(x) for x in v]
                result[k] = pd.concat(v, ignore_index=True).astype("Int32")
            elif v[0].dtype == "Int64":
                v = [x if isinstance(x, pd.Series) else pd.Series(x) for x in v]
                result[k] = pd.concat(v, ignore_index=True).astype("Int64")
            elif v[0].dtype == bool:
                result[k] = pd.Series(np.concatenate(v, axis=0)).astype("boolean")
            else:
                values = np.concatenate(v, axis=0)
                location = self.__column_index_2_tsblock_column_index_list[k]
                if location >= 0 and self.__data_type_for_tsblock_column[location] in (
                    TSDataType.OBJECT,
                    TSDataType.VARIANT,
                ):
                    # Preserve SQL NULL as None even when pandas infers a string column.
                    values = pd.Series(values, dtype=object)
                result[k] = values

        df = pd.DataFrame(result)
        df.columns = self.__column_name_list
        if start:
            # Infer dtypes before slicing, even when only nulls remain in a column.
            return df.iloc[start:].reset_index(drop=True)
        return df

    def fetch_results(self):
        if self.__is_closed:
            raise IoTDBConnectionException("This DataSet is already closed")
        request = TSFetchResultsReq(
            self.__session_id,
            self.__sql,
            self.__fetch_size,
            self.__query_id,
            True,
            self.__time_out,
            self.__statement_id,
        )
        try:
            resp = self.__client.fetchResultsV2(request)
            verify_success(resp.status)
            self.__more_data = resp.moreData
            if not resp.hasResultSet:
                self.__empty_resultSet = True
            else:
                self.__query_result = resp.queryResult
                self.__query_result_index = 0
            return resp.hasResultSet
        except TTransport.TException as e:
            raise IoTDBConnectionException(
                "Cannot fetch result from server, because of network connection: ", e
            )

    def find_column_name_by_index(self, column_index):
        if column_index <= 0:
            raise Exception("Column index should start from 1")
        if column_index > len(self.__column_name_list):
            raise Exception(
                "column index {} out of range {}".format(column_index, self.column_size)
            )
        return self.__column_name_list[column_index - 1]

    def get_fetch_size(self):
        return self.__fetch_size

    def set_fetch_size(self, fetch_size):
        self.__fetch_size = fetch_size

    def get_column_names(self):
        return self.__column_name_list

    def get_column_types(self):
        return self.__column_type_list
