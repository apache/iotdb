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
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from multiprocessing.reduction import ForkingPickler
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import test_pipeline_transport as transport
import torch

from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceRequestTransfer,
)
from iotdb.ainode.core.manager.inference_manager import InferenceManager
from iotdb.ainode.core.rpc.process_frontend import BackendBroker


class RequestTransferTest(unittest.TestCase):
    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_router_keeps_arrays_and_worker_restores_tensors_once(self):
        original = transport.PipelineTransportTest().request()
        envelope = InferenceRequestTransfer.from_request(original)
        self.assertIsInstance(envelope, InferenceRequestTransfer)
        first_wire = ForkingPickler.dumps(envelope)
        with patch(
            "torch.from_numpy", side_effect=AssertionError("router rebuilt tensor")
        ):
            router_request = pickle.loads(first_wire).into_request()
            second_wire = ForkingPickler.dumps(router_request)
        worker_request = pickle.loads(second_wire)
        torch.testing.assert_close(
            worker_request.inputs, original.inputs, equal_nan=True
        )
        torch.testing.assert_close(
            worker_request.model_inputs[0]["targets"],
            original.model_inputs[0]["targets"],
            equal_nan=True,
        )
        self.assertEqual(worker_request.inference_attrs, original.inference_attrs)
        self.assertEqual(worker_request.deadline, original.deadline)
        self.assertEqual(worker_request.req_id, original.req_id)
        self.assertNotIn("_cpu_array_ipc", worker_request.__dict__)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_partial_output_and_snapshot_isolation_survive_two_hops(self):
        original = InferenceRequest(
            "r", "model", inputs=torch.ones(1, 1, 4), output_length=4
        )
        original.write_step_output(torch.tensor([[[7.0, 8.0]]]))
        envelope = InferenceRequestTransfer.from_request(original)
        original.inputs.fill_(100)
        worker = pickle.loads(
            ForkingPickler.dumps(
                pickle.loads(ForkingPickler.dumps(envelope)).into_request()
            )
        )
        torch.testing.assert_close(worker.inputs, torch.ones(1, 1, 4))
        worker.write_step_output(torch.tensor([[[9.0, 10.0]]]))
        torch.testing.assert_close(
            worker.get_final_output(), torch.tensor([[[7.0, 8.0, 9.0, 10.0]]])
        )
        self.assertEqual(original.cur_step_idx, 2)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_large_and_unsupported_payloads_retain_legacy_transport(self):
        for request in [
            InferenceRequest("big", "model", inputs=torch.ones(1, 1, 100000)),
            InferenceRequest(
                "bf16", "model", inputs=torch.ones(1, 1, 4, dtype=torch.bfloat16)
            ),
        ]:
            self.assertIs(InferenceRequestTransfer.from_request(request), request)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "torch"})
    def test_default_torch_transport_is_unchanged(self):
        request = transport.PipelineTransportTest().request()
        self.assertIs(InferenceRequestTransfer.from_request(request), request)

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_invalid_numpy_target_input_is_not_implicitly_accepted(self):
        request = transport.PipelineTransportTest().request()
        request.model_inputs[0]["targets"] = np.ones((1, 4))
        router = InferenceRequestTransfer.from_request(request).into_request()
        worker = pickle.loads(ForkingPickler.dumps(router))
        self.assertIsInstance(worker.model_inputs[0]["targets"], np.ndarray)

    def broker(self, executor, run_cpu):
        manager = InferenceManager.__new__(InferenceManager)
        manager._accepting = True
        manager._result_wrapper_lock = threading.RLock()
        controller = MagicMock()
        controller.has_running_pools.return_value = False
        controller.requires_loaded_pool.return_value = False
        manager._runtime = SimpleNamespace(controller=controller, pending={})
        manager._cpu_slot = threading.BoundedSemaphore(1)
        manager._cpu_executor = executor
        manager._run_cpu = run_cpu
        broker = BackendBroker.__new__(BackendBroker)
        broker.manager = manager
        broker.admission = MagicMock()
        return broker

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_cpu_fallback_restores_before_model_use_and_releases_once(self):
        request = InferenceRequest(
            "r",
            "cpu",
            inputs=torch.ones(1, 1, 4),
            output_length=2,
            _deadline=time.monotonic() + 5,
        )

        def run_cpu(model_id, inputs, length, attrs):
            self.assertIsInstance(inputs[0]["targets"], torch.Tensor)
            return inputs[0]["targets"][:, :length]

        with ThreadPoolExecutor(max_workers=1) as executor:
            broker = self.broker(executor, run_cpu)
            result = broker.infer("key", InferenceRequestTransfer.from_request(request))
            np.testing.assert_array_equal(result, np.ones((1, 2)))
        broker.admission.release.assert_called_once_with("key", backend_done=True)
        self.assertTrue(broker.manager._cpu_slot.acquire(blocking=False))

    @patch.dict(os.environ, {"AINODE_REQUEST_IPC": "numpy"})
    def test_restore_failure_releases_cpu_and_admission(self):
        request = InferenceRequest(
            "r",
            "cpu",
            inputs=torch.ones(1, 1, 4),
            output_length=2,
            _deadline=time.monotonic() + 5,
        )
        with ThreadPoolExecutor(max_workers=1) as executor:
            broker = self.broker(executor, MagicMock())
            with patch.object(
                InferenceRequest,
                "restore_cpu_payload",
                side_effect=ValueError("bad state"),
            ):
                with self.assertRaisesRegex(ValueError, "bad state"):
                    broker.infer("key", InferenceRequestTransfer.from_request(request))
        broker.admission.release.assert_called_once_with("key", backend_done=True)
        self.assertTrue(broker.manager._cpu_slot.acquire(blocking=False))


if __name__ == "__main__":
    unittest.main()
