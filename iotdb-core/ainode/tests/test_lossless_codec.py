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
import unittest
from unittest.mock import patch

import numpy as np
import torch

from iotdb.ainode.core.inference.inference_request import InferenceRequest
from iotdb.ainode.core.util import serde


class LosslessCodecTest(unittest.TestCase):
    def test_default_output_wire_bytes_and_original_errors(self):
        for dtype in (
            torch.bool,
            torch.int32,
            torch.int64,
            torch.float32,
            torch.float64,
        ):
            for shape in ((1, 1), (3, 17), (4, 512)):
                matrix = torch.arange(shape[0] * shape[1]).reshape(shape).to(dtype)
                if dtype.is_floating_point and matrix.numel() >= 4:
                    matrix.flatten()[:4] = torch.tensor(
                        [float("nan"), float("inf"), -float("inf"), -0.0], dtype=dtype
                    )
                for value in (matrix, matrix[:, ::2], matrix.T):
                    with self.subTest(dtype=dtype, shape=shape, stride=value.stride()):
                        with patch.dict(os.environ, AINODE_RESULT_CODEC="pandas"):
                            expected = serde.convert_tensor_to_tsblock(value)
                        with patch.dict(os.environ), patch.object(
                            serde.pd,
                            "DataFrame",
                            side_effect=AssertionError("used Pandas"),
                        ):
                            os.environ.pop("AINODE_RESULT_CODEC", None)
                            self.assertEqual(
                                serde.convert_tensor_to_tsblock(value), expected
                            )
        for value in (
            torch.empty(1, 0),
            torch.empty(0, 4),
            torch.arange(4),
            torch.tensor(1.0),
        ):
            with self.subTest(shape=value.shape):
                with patch.dict(os.environ, AINODE_RESULT_CODEC="pandas"):
                    expected = serde.convert_tensor_to_tsblock(value)
                with patch.dict(os.environ), patch.object(
                    serde.pd, "DataFrame", wraps=serde.pd.DataFrame
                ) as dataframe:
                    os.environ.pop("AINODE_RESULT_CODEC", None)
                    self.assertEqual(serde.convert_tensor_to_tsblock(value), expected)
                    dataframe.assert_called_once()
        for value in (
            torch.ones(2, 3, dtype=torch.float16),
            torch.ones(2, 3, dtype=torch.bfloat16),
            torch.ones(2, 3, requires_grad=True),
            torch.ones(1, 2, 3),
        ):
            with self.subTest(dtype=value.dtype, shape=value.shape):
                with patch.dict(os.environ, AINODE_RESULT_CODEC="pandas"):
                    with self.assertRaises(Exception) as legacy:
                        serde.convert_tensor_to_tsblock(value)
                with patch.dict(os.environ):
                    os.environ.pop("AINODE_RESULT_CODEC", None)
                    with self.assertRaises(type(legacy.exception)) as default:
                        serde.convert_tensor_to_tsblock(value)
                self.assertEqual(str(default.exception), str(legacy.exception))

    def test_input_decode_matches_values_types_shapes_and_signed_zero(self):
        arrays = [
            np.array([-0.0, 0.0, np.nan, np.inf, -np.inf, 1e200], dtype=">f8"),
            np.array(
                [-(2**63), -(2**40) - 1, -1, 0, 2**40 + 1, 2**63 - 1], dtype=">i8"
            ),
            np.array([True, False, True, False, True, False]),
            np.array([], dtype=">f4"),
        ]
        groups = [[a] for a in arrays] + [[arrays[0], arrays[1]]]
        for columns in groups:
            outputs = []
            for mode in ("torch", "numpy"):
                with patch.dict(os.environ, AINODE_INPUT_CODEC=mode), patch.object(
                    serde,
                    "deserialize",
                    return_value=(
                        None,
                        [x.copy() for x in columns],
                        None,
                        len(columns[0]),
                    ),
                ):
                    outputs.append(serde.convert_tsblock_to_tensor(b"fixture"))
            expected, actual = outputs
            torch.testing.assert_close(actual, expected, rtol=0, atol=0, equal_nan=True)
            self.assertEqual(actual.dtype, torch.float32)
            self.assertEqual(actual.device.type, "cpu")
            np.testing.assert_array_equal(
                np.signbit(actual.numpy()), np.signbit(expected.numpy())
            )
        for mode in ("torch", "numpy"):
            with patch.dict(os.environ, AINODE_INPUT_CODEC=mode), patch.object(
                serde,
                "deserialize",
                return_value=(None, [np.array(["1", "2"], dtype=object)], None, 2),
            ):
                with self.assertRaises(TypeError):
                    serde.convert_tsblock_to_tensor(b"fixture")

    def test_input_decode_preserves_tsblock_positions_with_nulls(self):
        columns = [np.array([1.0, 3.0], dtype=">f8"), np.array([2, 4, 6], dtype=">i4")]
        nulls = [np.array([False, True, False]), None]
        expected = torch.tensor([[[1.0, float("nan"), 3.0], [2.0, 4.0, 6.0]]])
        for mode in ("torch", "numpy"):
            with (
                patch.dict(os.environ, AINODE_INPUT_CODEC=mode),
                patch.object(
                    serde, "deserialize", return_value=(None, columns, nulls, 3)
                ),
            ):
                actual = serde.convert_tsblock_to_tensor(b"fixture")
                torch.testing.assert_close(actual, expected, equal_nan=True)

    def test_reused_inputs_preserve_request_and_partial_completion(self):
        for targets in (1, 3):
            raw = torch.arange(targets * 8, dtype=torch.float32).reshape(1, targets, 8)
            items = [{"targets": raw[0]}]
            default = InferenceRequest(
                "r", "model", model_inputs=items, output_length=4, _deadline=1234.0
            )
            reused = InferenceRequest(
                "r",
                "model",
                inputs=raw,
                model_inputs=items,
                output_length=4,
                _deadline=1234.0,
            )
            torch.testing.assert_close(default.inputs, reused.inputs, rtol=0, atol=0)
            for req in (default, reused):
                req.write_step_output(torch.ones(1, targets, 2))
                req.write_step_output(torch.full((1, targets, 2), 2.0))
            torch.testing.assert_close(
                default.get_final_output(), reused.get_final_output(), rtol=0, atol=0
            )
            self.assertEqual(default.deadline, reused.deadline)

    def test_forecast_reuses_batch_without_changing_multitarget_response(self):
        from test_inference_safety import InferenceSafetyTest

        from iotdb.thrift.ainode.ttypes import TForecastReq

        raw = torch.arange(24, dtype=torch.float32).reshape(3, 8)
        encoded = serde.convert_tensor_to_tsblock(raw)
        responses = []
        for reuse in ("0", "1"):
            manager = InferenceSafetyTest().manager()

            def execute(runtime, model_id, deadline, make_request, cpu_args, release):
                req = make_request()
                self.assertEqual(tuple(req.inputs.shape), (1, 3, 8))
                release()
                return req.inputs[:, :, -4:]

            manager._execute_prepared = execute
            with patch.dict(os.environ, AINODE_REUSE_INPUTS=reuse):
                if reuse == "1":
                    with patch(
                        "torch.stack", side_effect=AssertionError("redundant stack")
                    ):
                        response = manager.forecast(
                            TForecastReq(
                                modelId="chronos2",
                                inputData=encoded,
                                outputLength=4,
                                options={},
                            )
                        )
                else:
                    response = manager.forecast(
                        TForecastReq(
                            modelId="chronos2",
                            inputData=encoded,
                            outputLength=4,
                            options={},
                        )
                    )
            self.assertEqual(response.status.code, 200)
            responses.append(response.forecastResult)
        self.assertEqual(responses[0], responses[1])


if __name__ == "__main__":
    unittest.main()
