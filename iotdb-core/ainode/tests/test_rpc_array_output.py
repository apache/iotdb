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
import queue
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from iotdb.ainode.core.inference.inference_request import InferenceResult
from iotdb.ainode.core.manager.inference_manager import InferenceManager
from iotdb.ainode.core.util import serde


class RpcArrayOutputTest(unittest.TestCase):
    def test_tensor_api_unchanged_and_rpc_array_avoids_tensor_creation(self):
        values = np.arange(24, dtype=np.float32).reshape(1, 3, 8)
        result = InferenceResult("r", values)
        self.assertIsInstance(result.get_final_output(), torch.Tensor)
        with patch("torch.from_numpy", side_effect=AssertionError("redundant Tensor")):
            self.assertIs(result.get_rpc_output(), values)
        failed = InferenceResult("r", None, "failed")
        for method in (failed.get_rpc_output, failed.get_final_output):
            with self.assertRaisesRegex(ValueError, "Failed inference"):
                method()

    def test_native_array_default_wire_encoding_matches_explicit_pandas(self):
        for dtype in (np.bool_, np.int32, np.int64, np.float32, np.float64):
            values = np.arange(24).reshape(3, 8).astype(dtype)
            if np.issubdtype(dtype, np.floating):
                values[0, :4] = [np.nan, np.inf, -np.inf, -0.0]
            elif dtype is np.bool_:
                values.view(np.uint8)[0, 2] = 0xFF
            for array in (values, values[:, ::2], values.T, values[:, :0], values[0]):
                with self.subTest(
                    dtype=dtype, shape=array.shape, strides=array.strides
                ):
                    with patch.dict(
                        os.environ, AINODE_RESULT_CODEC="pandas"
                    ), patch.object(
                        serde.pd, "DataFrame", wraps=serde.pd.DataFrame
                    ) as pandas_dataframe:
                        reference = serde.convert_tensor_to_tsblock(array)
                        pandas_dataframe.assert_called_once()
                    with patch.dict(os.environ), patch.object(
                        serde.pd, "DataFrame", wraps=serde.pd.DataFrame
                    ) as dataframe:
                        os.environ.pop("AINODE_RESULT_CODEC", None)
                        self.assertEqual(
                            serde.convert_tensor_to_tsblock(array), reference
                        )
                        self.assertEqual(
                            dataframe.call_count, int(array.ndim != 2 or not array.size)
                        )
        for invalid in (
            np.ones((2, 3), dtype=np.dtype(np.float32).newbyteorder("S")),
            np.ones((1, 2, 3)),
            np.array(1.0),
        ):
            with self.subTest(dtype=invalid.dtype, shape=invalid.shape):
                with patch.dict(os.environ, AINODE_RESULT_CODEC="pandas"):
                    with self.assertRaises(Exception) as legacy:
                        serde.convert_tensor_to_tsblock(invalid)
                with patch.dict(os.environ):
                    os.environ.pop("AINODE_RESULT_CODEC", None)
                    with self.assertRaises(type(legacy.exception)) as default:
                        serde.convert_tensor_to_tsblock(invalid)
                self.assertEqual(str(default.exception), str(legacy.exception))

    def test_result_handler_selects_array_without_changing_completion(self):
        for mode in (None, "numpy"):
            manager = InferenceManager.__new__(InferenceManager)
            results = queue.Queue()
            runtime = SimpleNamespace(
                queue=SimpleNamespace(get=results.get_nowait),
                controller=SimpleNamespace(stopping=True),
            )
            values = np.arange(8, dtype=np.float32).reshape(1, 1, 8)
            results.put(InferenceResult("r", values))
            completed = []

            def finish(runtime, req_id, output, error):
                completed.append((req_id, output, error))

            manager._finish_request = finish
            with patch.dict(os.environ):
                if mode is None:
                    os.environ.pop("AINODE_RESULT_FORMAT", None)
                else:
                    os.environ["AINODE_RESULT_FORMAT"] = mode
                manager._handle_results(runtime)
            self.assertEqual(completed[0][0], "r")
            self.assertIsNone(completed[0][2])
            self.assertIsInstance(
                completed[0][1], np.ndarray if mode == "numpy" else torch.Tensor
            )
            np.testing.assert_array_equal(np.asarray(completed[0][1]), values)


if __name__ == "__main__":
    unittest.main()
