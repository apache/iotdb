# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import test_inference_inputs as input_tests
import torch

from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceRequestProxy,
)
from iotdb.ainode.core.inference.pool_controller import PoolController
from iotdb.ainode.core.manager.inference_manager import InferenceManager
from iotdb.ainode.core.util.atmoic_int import AtomicInt
from iotdb.ainode.core.util.serde import convert_tensor_to_tsblock
from iotdb.thrift.ainode.ttypes import TForecastReq


class InferenceSafetyTest(unittest.TestCase):
    def manager(self):
        manager = InferenceManager.__new__(InferenceManager)
        manager._accepting = True
        manager._inflight_slots = threading.BoundedSemaphore(1)
        manager._result_wrapper_lock = threading.RLock()
        manager._model_manager = MagicMock()
        manager._model_manager.is_model_registered.return_value = False
        controller = MagicMock()
        controller.worker_fault.return_value = None
        manager._runtime = SimpleNamespace(
            pending={}, controller=controller, fault=None, retired=False
        )
        manager._stopping = threading.Event()
        manager._wake_watchdog = threading.Event()
        return manager

    def controller(self):
        with patch("iotdb.ainode.core.inference.pool_controller.ModelManager"):
            controller = PoolController(None)
        self.addCleanup(lambda: controller.stop(time.monotonic() + 5))
        return controller

    def request(self, name="r", deadline=None):
        return InferenceRequest(
            name,
            "sundial",
            inputs=torch.ones(1, 1, 4),
            output_length=2,
            _deadline=deadline,
        )

    def test_timeout_retains_physical_work_and_late_completion_releases_once(self):
        manager = self.manager()
        release = MagicMock()
        request = self.request(deadline=time.monotonic() + 0.1)
        counter = AtomicInt(1)

        def dispatch(req, proxy):
            proxy.set_counter(counter)

        runtime = manager._runtime
        runtime.controller.add_request.side_effect = dispatch
        wait = manager._submit_prepared(
            runtime, request.model_id, request.deadline, lambda: request, None, release
        )
        with self.assertRaises(TimeoutError):
            wait()
        self.assertIn(request.req_id, runtime.pending)
        self.assertEqual(counter.get(), 1)
        release.assert_not_called()
        manager._finish_request(runtime, request.req_id, output="done")
        manager._finish_request(runtime, request.req_id, output="duplicate")
        self.assertEqual(counter.get(), 0)
        release.assert_called_once()

    def test_proxy_completion_is_idempotent(self):
        proxy = InferenceRequestProxy("r")
        counter = AtomicInt(1)
        proxy.set_counter(counter)
        self.assertTrue(proxy.set_exception(ValueError("first")))
        self.assertFalse(proxy.set_result("late"))
        self.assertEqual(counter.get(), 0)
        with self.assertRaisesRegex(ValueError, "first"):
            proxy.wait_for_result()

    def test_dispatch_failure_releases_work_slot(self):
        manager = self.manager()
        release = MagicMock()
        runtime = manager._runtime
        runtime.controller.add_request.side_effect = RuntimeError("unavailable")
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            manager._submit_prepared(
                runtime, "sundial", None, self.request, None, release
            )
        release.assert_called_once()
        self.assertFalse(runtime.pending)

    def test_overload_rejects_before_decoding(self):
        manager = self.manager()
        manager._inflight_slots.acquire()
        with patch(
            "iotdb.ainode.core.manager.inference_manager.convert_tsblock_to_tensor"
        ) as decode:
            result = manager.forecast(
                TForecastReq(modelId="sundial", inputData=b"", outputLength=2)
            )
        self.assertNotEqual(result.status.code, 200)
        self.assertIn("capacity", result.status.message)
        decode.assert_not_called()

    def test_no_implicit_cpu_fallback_for_managed_model(self):
        manager = self.manager()
        manager._runtime.controller.has_running_pools.return_value = False
        manager._runtime.controller.requires_loaded_pool.return_value = True
        module = "iotdb.ainode.core.manager.inference_manager"
        with (
            patch(
                module + ".convert_tsblock_to_tensor", return_value=torch.ones(1, 1, 4)
            ),
            patch(module + ".load_pipeline") as load,
        ):
            result = manager.forecast(
                TForecastReq(modelId="sundial", inputData=b"", outputLength=2)
            )
        self.assertNotEqual(result.status.code, 200)
        load.assert_not_called()
        self.assertTrue(manager._inflight_slots.acquire(blocking=False))

    def test_worker_fault_seals_generation_before_releasing_work(self):
        manager = self.manager()
        request = self.request()
        proxy = InferenceRequestProxy("r")
        proxy.assigned_pool_id = 3
        release = MagicMock()
        runtime = manager._runtime
        runtime.controller.worker_fault.return_value = "worker died"
        runtime.pending["r"] = (request, proxy, release)
        manager._check_workers()
        self.assertFalse(manager._accepting)
        manager._finish_request(runtime, "r", output="late")
        release.assert_not_called()
        runtime.controller.begin_stop.assert_called_once()
        manager._finish_request(runtime, "r", error=runtime.fault, retiring=True)
        release.assert_called_once()
        with self.assertRaisesRegex(Exception, "worker died"):
            proxy.wait_for_result()

    def test_completed_request_does_not_misclassify_graceful_unload_as_failure(self):
        manager = self.manager()
        request = self.request()
        proxy = InferenceRequestProxy("r")
        proxy.assigned_pool_id = 3
        release = MagicMock()
        runtime = manager._runtime
        runtime.pending["r"] = (request, proxy, release)

        def worker_check_after_completion():
            manager._finish_request(runtime, "r", output="done")
            return None

        runtime.controller.worker_fault.side_effect = worker_check_after_completion
        manager._check_workers()
        self.assertTrue(manager._accepting)
        runtime.controller.begin_stop.assert_not_called()
        release.assert_called_once()

    def test_expired_request_is_not_executed_or_grouped(self):
        bad = self.request("expired", time.monotonic() - 1)
        good = self.request("live", time.monotonic() + 5)
        pool = input_tests.InferenceInputsTest().pool([bad, good])
        pool._step()
        results = [pool._finished_queue.get_nowait() for _ in range(2)]
        self.assertIn("deadline", results[0].error)
        self.assertIsNone(results[1].error)
        self.assertEqual(len(pool._inference_pipeline.calls[0][0]), 1)

    def test_missing_values_do_not_poison_unrelated_ordinary_request(self):
        bad, good = self.request("missing"), self.request("live")
        bad.model_inputs[0]["targets"][0, 0] = float("nan")
        pool = input_tests.InferenceInputsTest().pool([bad, good])
        pool._step()
        results = [pool._finished_queue.get_nowait() for _ in range(2)]
        self.assertIn("repaired", results[0].error)
        self.assertIsNone(results[1].error)

    def test_lifecycle_command_order_is_not_filtered_by_transient_residency(self):
        manager = self.manager()
        devices = [torch.device("cpu")]
        controller = manager._runtime.controller
        controller.has_request_pools.return_value = True
        manager.load_model("sundial", devices)
        controller.load_model.assert_called_once_with("sundial", devices)
        controller.has_request_pools.return_value = False
        manager.unload_model("sundial", devices)
        controller.unload_model.assert_called_once_with("sundial", devices)

    def test_pending_load_is_managed_before_worker_registration(self):
        controller = PoolController.__new__(PoolController)
        controller._registry_lock = threading.RLock()
        controller._managed_models = set()
        controller._desired = {}
        controller._stop_event = threading.Event()
        controller._transition_counts = {}
        controller._task_queue = MagicMock()
        controller._request_pool_map = {}
        controller.load_model("sundial", [torch.device("cpu")])
        self.assertTrue(controller.requires_loaded_pool("sundial"))
        with self.assertRaisesRegex(Exception, "loading or unloading"):
            controller.add_request(self.request(), InferenceRequestProxy("r"))

    def test_load_and_recovery_share_one_pool_per_device(self):
        controller = PoolController.__new__(PoolController)
        controller._registry_lock = threading.RLock()
        controller._managed_models = set()
        controller._desired = {}
        controller._stop_event = threading.Event()
        controller._transition_counts = {}
        controller._task_queue = MagicMock()
        controller._expand_pools_on_device = MagicMock()
        controller.worker_fault = MagicMock(return_value=None)
        device = torch.device("cpu")

        controller.load_model("sundial", [device])
        controller.load_model("chronos2", [device])
        self.assertEqual(controller._task_queue.put_nowait.call_count, 1)
        self.assertEqual(controller.desired_residency()[0], {("sundial", device)})

        controller.unload_model("sundial", [device])
        controller.load_model("chronos2", [device])
        self.assertEqual(controller._task_queue.put_nowait.call_count, 3)
        desired, managed = controller.desired_residency()
        self.assertEqual(desired, {("chronos2", device)})
        controller.restore_residency(desired, managed, 123.0)
        controller._expand_pools_on_device.assert_called_once_with(
            "chronos2", device, 1, 123.0
        )

    def test_failed_load_preserves_a_newer_queued_load_after_unload(self):
        controller = self.controller()
        device = torch.device("cpu")
        retry_queued = threading.Event()
        retry_started = threading.Event()
        finish_retry = threading.Event()
        after_unload = []

        def check_memory(_):
            if retry_queued.is_set():
                retry_started.set()
                finish_retry.wait(5)
            else:
                controller.unload_model("sundial", [device])
                after_unload.append(controller.desired_residency())
                controller.load_model("sundial", [device])
                retry_queued.set()
            return {"free_mem": 0}

        with patch(
            "iotdb.ainode.core.manager.utils.evaluate_system_resources",
            side_effect=check_memory,
        ):
            try:
                controller.load_model("sundial", [device])
                self.assertTrue(retry_started.wait(5))
                self.assertEqual(after_unload, [(set(), {"sundial"})])
                self.assertEqual(
                    controller.desired_residency()[0], {("sundial", device)}
                )
                self.assertFalse(controller.has_pool_on_device(device))
            finally:
                finish_retry.set()

    def test_noop_unload_keeps_cpu_forecast_available(self):
        manager = self.manager()
        controller = self.controller()
        manager._runtime.controller = controller
        manager._backend = SimpleNamespace(torch_device=torch.device)
        manager._cpu_slot = threading.BoundedSemaphore(1)
        device = torch.device("cpu")
        request = TForecastReq(
            modelId="sundial",
            inputData=convert_tensor_to_tsblock(torch.ones(1, 4)),
            outputLength=2,
        )

        self.assertEqual(manager.unload_model("sundial", [device]).code, 200)
        self.assertEqual(controller.desired_residency(), (set(), set()))
        self.assertTrue(controller._task_queue.empty())
        with (
            ThreadPoolExecutor(max_workers=1) as executor,
            patch(
                "iotdb.ainode.core.manager.inference_manager.load_pipeline",
                return_value=input_tests.RecordingPipeline(),
            ) as load,
        ):
            manager._cpu_executor = executor
            response = manager.forecast(request)
        self.assertEqual(response.status.code, 200, response.status.message)
        self.assertEqual(len(response.forecastResult), 1)
        load.assert_called_once()


if __name__ == "__main__":
    unittest.main()
