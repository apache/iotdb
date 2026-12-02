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
import pickle
import unittest
from multiprocessing.reduction import ForkingPickler
from unittest.mock import patch

import numpy as np
import test_inference_inputs as input_tests
import torch

from iotdb.ainode.core.inference.inference_request import InferenceRequest


class PipelineTransportTest(unittest.TestCase):
    def request(self):
        return InferenceRequest(
            "r",
            "model",
            output_length=4,
            model_inputs=[{"targets": torch.tensor([[1.0, float("nan"), 3.0, 4.0]])}],
            _deadline=12345.0,
            inference_attrs={"batch_size": 3},
        )

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_small_payload_uses_no_torch_storage_reducer(self):
        request = self.request()
        with patch(
            "torch.multiprocessing.reductions.reduce_storage",
            side_effect=AssertionError("storage handle used"),
        ):
            data = ForkingPickler.dumps(request)
        self.assertNotIn(b"rebuild_storage_fd", bytes(data))
        restored = pickle.loads(data)
        torch.testing.assert_close(
            restored.model_inputs[0]["targets"],
            request.model_inputs[0]["targets"],
            equal_nan=True,
        )
        self.assertEqual(restored.deadline, request.deadline)
        self.assertEqual(restored.inference_attrs, request.inference_attrs)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_partial_output_survives_roundtrip(self):
        request = self.request()
        request.write_step_output(torch.tensor([[[7.0, 8.0]]]))
        restored = pickle.loads(ForkingPickler.dumps(request))
        restored.write_step_output(torch.tensor([[[9.0, 10.0]]]))
        torch.testing.assert_close(
            restored.get_final_output(), torch.tensor([[[7.0, 8.0, 9.0, 10.0]]])
        )
        self.assertEqual(request.cur_step_idx, 2)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_large_payload_retains_torch_transport(self):
        request = InferenceRequest("r", "model", inputs=torch.ones(1, 1, 100000))
        self.assertNotIn("_cpu_array_ipc", request.__getstate__())

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_invalid_raw_array_stays_invalid(self):
        request = self.request()
        request.model_inputs[0]["targets"] = np.ones((1, 4))
        restored = pickle.loads(ForkingPickler.dumps(request))
        self.assertIsInstance(restored.model_inputs[0]["targets"], np.ndarray)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_bfloat16_retains_dtype_via_torch_fallback(self):
        request = InferenceRequest(
            "r", "model", inputs=torch.ones(1, 1, 4, dtype=torch.bfloat16)
        )
        restored = pickle.loads(ForkingPickler.dumps(request))
        self.assertEqual(restored.inputs.dtype, torch.bfloat16)

    def test_cpu_outputs_never_roundtrip_through_gpu_buffers(self):
        request = InferenceRequest(
            "r", "model", inputs=torch.ones(1, 1, 4), output_length=2
        )
        pool = input_tests.InferenceInputsTest().pool([request])
        pool.device = torch.device("cuda")
        pool._inference_pipeline.input_device = torch.device("cpu")

        def move(value, device):
            if torch.device(device).type != "cpu":
                raise AssertionError("unnecessary GPU result copy")
            return value

        pool._backend.move_tensor = move
        pool._step()
        result = pool._finished_queue.get_nowait()
        self.assertIsNone(result.error)
        self.assertEqual(result.get_final_output().device.type, "cpu")
        torch.testing.assert_close(result.get_final_output(), torch.ones(1, 1, 2))


if __name__ == "__main__":
    unittest.main()
