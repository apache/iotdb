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


import unittest
from unittest.mock import patch

import numpy as np

from iotdb.utils.iotdb_rpc_dataset import IoTDBRpcDataSet


class NumericInputPagesTest(unittest.TestCase):
    def test_numeric_sdk_decode_keeps_null_positions_and_default_datetime(self):
        dataset = IoTDBRpcDataSet.__new__(IoTDBRpcDataSet)
        attrs = {
            "ignore_timestamp": True,
            "_IoTDBRpcDataSet__column_index_2_tsblock_column_index_list": [0],
            "_IoTDBRpcDataSet__query_result_index": 0,
            "_IoTDBRpcDataSet__query_result": [b"page"],
            "_IoTDBRpcDataSet__data_type_for_tsblock_column": [8],
            "_IoTDBRpcDataSet__time_precision": "us",
            "_IoTDBRpcDataSet__zone_id": "Asia/Shanghai",
        }
        for name, value in attrs.items():
            setattr(dataset, name, value)
        page = (
            np.arange(3),
            [np.array([1001, 3001], dtype=">i8")],
            [[False, True, False]],
            3,
        )
        with patch("iotdb.utils.iotdb_rpc_dataset.deserialize", return_value=page):
            output = dataset._process_buffer()[0][0]
        self.assertIsNone(output[1])
        self.assertEqual(output[0].value // 1000000, 1)
        self.assertEqual(output[2].value // 1000000, 3)


if __name__ == "__main__":
    unittest.main()
