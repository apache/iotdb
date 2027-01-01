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
from typing import Optional

import pandas as pd
from iotdb.utils.Field import Field
from iotdb.utils.iotdb_rpc_dataset import IoTDBRpcDataSet

# for package
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.RowRecord import RowRecord

logger = logging.getLogger("IoTDB")


class SessionDataSet(object):
    def __init__(
        self,
        sql,
        column_name_list,
        column_type_list,
        column_name_index,
        query_id,
        statement_id,
        client,
        session_id,
        query_result,
        ignore_timestamp,
        time_out,
        more_data,
        fetch_size,
        zone_id,
        time_precision,
        column_index_2_tsblock_column_index_list,
    ):
        self.iotdb_rpc_data_set = IoTDBRpcDataSet(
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
        )
        field_start = 0 if ignore_timestamp else 1
        self.__field_types = self.iotdb_rpc_data_set.get_column_types()[field_start:]
        self.__zone_id = zone_id
        self.__time_precision = time_precision
        self.row_index = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close_operation_handle()

    def get_fetch_size(self):
        return self.iotdb_rpc_data_set.get_fetch_size()

    def set_fetch_size(self, fetch_size):
        self.iotdb_rpc_data_set.set_fetch_size(fetch_size)

    def get_column_names(self):
        return self.iotdb_rpc_data_set.get_column_names()

    def get_column_types(self):
        return self.iotdb_rpc_data_set.get_column_types()

    def has_next(self):
        return self.iotdb_rpc_data_set.next()

    def next(self):
        """Return the next row, whose fields remain valid after subsequent reads."""
        if not self.has_next():
            return None
        return self._construct_row_record()

    def _construct_row_record(self):
        row = self.iotdb_rpc_data_set._pop_row()
        if row is None:
            return None
        if self.iotdb_rpc_data_set.ignore_timestamp:
            timestamp, values = 0, row
        else:
            timestamp, values = row[0], row[1:]
        fields = []
        for data_type, value in zip(self.__field_types, values):
            field = Field(data_type, value, self.__zone_id, self.__time_precision)
            if data_type == TSDataType.VARIANT and value is not None:
                field = field.get_variant()
            fields.append(field)
        return RowRecord(timestamp, fields)

    def construct_row_record_from_data_frame(self):
        return self._construct_row_record()

    def close_operation_handle(self):
        self.iotdb_rpc_data_set.close()

    def has_next_df(self) -> bool:
        """
        Evaluate if there are more DataFrames to be fetched.
        :return: whether there are more DataFrames to be fetched
        """
        rpc_ds = self.iotdb_rpc_data_set
        return rpc_ds._has_buffered_data() or rpc_ds.next()

    def next_df(self) -> Optional[pd.DataFrame]:
        """
        Get the next DataFrame from the result set.
        Each returned DataFrame contains exactly fetch_size rows,
        except for the last DataFrame which may contain fewer rows.
        :return: the next DataFrame, or None if no more data
        """
        return self.iotdb_rpc_data_set.next_dataframe()

    def todf(self) -> pd.DataFrame:
        return result_set_to_pandas(self)


def result_set_to_pandas(result_set: SessionDataSet) -> pd.DataFrame:
    """
    Transforms a SessionDataSet from IoTDB to a Pandas Data Frame
    Each Field from IoTDB is a column in Pandas
    :param result_set:
    :return:
    """
    return result_set.iotdb_rpc_data_set.result_set_to_pandas()


def get_typed_point(field: Field, none_value=None):
    if field.is_null():
        return none_value

    choices = {
        # In Case of Boolean, cast to 0 / 1
        TSDataType.BOOLEAN: lambda f: 1 if f.get_bool_value() else 0,
        TSDataType.TEXT: lambda f: f.get_string_value(),
        TSDataType.FLOAT: lambda f: f.get_float_value(),
        TSDataType.INT32: lambda f: f.get_int_value(),
        TSDataType.DOUBLE: lambda f: f.get_double_value(),
        TSDataType.INT64: lambda f: f.get_long_value(),
        TSDataType.TIMESTAMP: lambda f: f.get_timestamp_value(),
        TSDataType.STRING: lambda f: f.get_string_value(),
        TSDataType.DATE: lambda f: f.get_date_value(),
        TSDataType.BLOB: lambda f: f.get_binary_value(),
        TSDataType.OBJECT: lambda f: f.get_string_value(),
        TSDataType.VARIANT: lambda f: f.get_variant_value(),
    }

    result_next_type: TSDataType = field.get_data_type()

    if result_next_type in choices.keys():
        return choices.get(result_next_type)(field)
    elif result_next_type is None:
        return none_value
    else:
        raise Exception(f"Unknown DataType {result_next_type}!")
