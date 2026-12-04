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
import signal
import struct
import subprocess
import sys
import threading
import time
import unittest
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from iotdb.ainode.core.inference import pool_controller
from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceResult,
)
from iotdb.ainode.core.inference.inference_request_pool import InferenceRequestPool
from iotdb.ainode.core.manager import inference_manager, utils
from iotdb.ainode.core.rpc.process_frontend import BackendBroker, LeaseRegistry
from iotdb.thrift.common.ttypes import TSStatus

WORKER_STARTUP_TIMEOUT = 45


class RecoveryWorker(InferenceRequestPool):
    def run(self):
        self._waiting_queue._writer.close()
        self._finished_queue._reader.close()
        if self.model_info.model_id == "chronos2" and self.device.index == 1:
            self._finished_queue.put((self.pool_id, "Fixture model load failed"))
            return
        self._finished_queue.put((self.pool_id, None))
        while not self._stop_event.is_set():
            try:
                request = self._waiting_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            offset = request.inference_attrs.get("offset", 0)
            if offset == "half-frame":
                self._finished_queue._wlock.acquire()
                os.write(
                    self._finished_queue._writer.fileno(),
                    struct.pack("!i", 4096) + b"x",
                )
                while True:
                    time.sleep(1)
            if offset == "request-error":
                self._finished_queue.put(
                    InferenceResult(request.req_id, error="Invalid model option")
                )
                continue
            values = np.full(
                (1, 1, request.output_length), int(offset), dtype=np.float32
            )
            self._finished_queue.put(InferenceResult(request.req_id, values))


class InferenceRecoveryTest(unittest.TestCase):
    def _run_bounded_fixture(self, case):
        with subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), case],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        ) as process:
            try:
                output, _ = process.communicate(timeout=180)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                output, _ = process.communicate()
                self.fail(f"Recovery fixture hung:\n{output.decode(errors='replace')}")
            self.assertEqual(process.returncode, 0, output.decode(errors="replace"))

    def test_partial_frame_and_old_lease_do_not_reach_new_pool(self):
        self._run_bounded_fixture("half-frame")

    def test_idle_exit_and_stop_during_backoff(self):
        self._run_bounded_fixture("idle")

    def test_unconfirmed_teardown_keeps_pending_and_blocks_replacement(self):
        manager = inference_manager.InferenceManager.__new__(
            inference_manager.InferenceManager
        )
        manager._new_runtime = MagicMock()
        controller = MagicMock()
        controller.desired_residency.return_value = (set(), set())
        controller.stop.side_effect = RuntimeError(
            "Could not confirm all model workers exited"
        )
        release = MagicMock()
        proxy = MagicMock()
        runtime = SimpleNamespace(
            retired=False,
            fault="lost worker",
            controller=controller,
            pending={"old": (None, proxy, release)},
        )
        with self.assertRaisesRegex(RuntimeError, "Could not confirm"):
            manager._recover(runtime)
        self.assertIn("old", runtime.pending)
        manager._new_runtime.assert_not_called()
        release.assert_not_called()
        proxy.set_exception.assert_not_called()

    def test_failed_candidates_are_retired_within_the_retry_budget(self):
        manager = inference_manager.InferenceManager.__new__(
            inference_manager.InferenceManager
        )
        manager._stopping = threading.Event()
        manager._result_wrapper_lock = threading.RLock()
        manager._restart_times = deque()
        manager._RECOVERY_DELAYS = (0, 0, 0)
        manager._accepting = False
        old = MagicMock()
        old.controller.desired_residency.return_value = (set(), set())
        candidates = [MagicMock() for _ in range(3)]
        for candidate in candidates:
            candidate.controller.restore_residency.side_effect = RuntimeError(
                "load failed"
            )
        manager._new_runtime = MagicMock(side_effect=candidates)
        manager._retire_runtime = MagicMock()
        with self.assertRaisesRegex(RuntimeError, "budget exhausted"):
            manager._recover(old)
        self.assertEqual(manager._new_runtime.call_count, 3)
        self.assertEqual(
            [call.args[0] for call in manager._retire_runtime.call_args_list],
            [old, *candidates],
        )
        self.assertFalse(manager._accepting)
        self.assertIsNone(manager._candidate)


class RecoveryFixture(unittest.TestCase):
    def wait_until(self, condition, seconds=14):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if condition():
                return
            time.sleep(0.02)
        self.fail("Recovery condition did not become true")

    def request(self, model="chronos2", offset=4, timeout=8):
        return InferenceRequest(
            "reused-id",
            model,
            inputs=torch.ones(1, 1, 4),
            output_length=2,
            inference_attrs={"offset": offset},
            _deadline=time.monotonic() + timeout,
        )

    def setUp(self):
        fake_models = SimpleNamespace(
            is_model_registered=lambda _: True,
            get_model_info=lambda model_id: SimpleNamespace(
                model_id=model_id, max_output_length=None
            ),
        )
        patches = (
            patch.object(inference_manager, "ModelManager", return_value=fake_models),
            patch.object(pool_controller, "ModelManager", return_value=fake_models),
            patch.object(pool_controller, "InferenceRequestPool", RecoveryWorker),
            patch.object(
                utils,
                "evaluate_system_resources",
                return_value={"total_mem": 2**45, "free_mem": 2**45},
            ),
            patch.object(
                inference_manager.InferenceManager, "_RECOVERY_DELAYS", (0.5, 1, 2)
            ),
            patch.object(
                inference_manager.InferenceManager,
                "_START_TIMEOUT",
                WORKER_STARTUP_TIMEOUT,
            ),
            patch.dict(
                os.environ, AINODE_REQUEST_IPC="numpy", AINODE_FRONTEND_PROCESSES="0"
            ),
        )
        for patcher in patches:
            patcher.start()
            self.addCleanup(patcher.stop)
        self.manager = inference_manager.InferenceManager()
        self.addCleanup(self.manager.stop)
        self.device = torch.device("cpu")
        self.broker = BackendBroker(
            SimpleNamespace(
                _inference_manager=self.manager,
                _ensure_model_is_registered=lambda _: TSStatus(code=200),
            )
        )
        self.broker.admission = LeaseRegistry(3)

    def load(self, *models):
        for index, model in enumerate(models):
            device = self.device if index == 0 else torch.device("cpu", index)
            self.assertEqual(self.manager.load_model(model, [device]).code, 200)
        self.wait_until(
            lambda: all(
                self.manager._runtime.controller.has_running_pools(model)
                for model in models
            ),
            seconds=WORKER_STARTUP_TIMEOUT,
        )

    def prepare(self, key, model="chronos2"):
        status, admitted, _ = self.broker.prepare(model, key, owner=11)
        self.assertEqual(status.code, 200, status.message)
        self.assertTrue(admitted)

    def assert_exited(self, *pids):
        for pid in pids:
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def scenario_half_frame(self):
        old = self.manager._runtime
        failed_device = torch.device("cpu", 1)
        self.assertEqual(
            self.manager.load_model("chronos2", [self.device, failed_device]).code, 200
        )
        self.wait_until(
            lambda: not old.controller._transition_counts["chronos2"],
            seconds=WORKER_STARTUP_TIMEOUT,
        )
        self.assertEqual(
            old.controller.desired_residency()[0], {("chronos2", self.device)}
        )
        self.assertTrue(old.controller.has_running_pools("chronos2"))
        self.assertFalse(old.controller.has_pool_on_device(failed_device))
        self.assertEqual(self.manager.load_model("sundial", [failed_device]).code, 200)
        self.wait_until(
            lambda: old.controller.has_running_pools("sundial"),
            seconds=WORKER_STARTUP_TIMEOUT,
        )
        self.assertEqual(
            old.controller.desired_residency()[0],
            {("chronos2", self.device), ("sundial", failed_device)},
        )
        self.assertEqual(self.manager.unload_model("timer_xl", [self.device]).code, 200)
        workers = old.controller.pool_snapshot()
        victim = old.controller.get_request_pool(
            "chronos2",
            self.device,
            old.controller.get_pool_ids("chronos2", self.device)[0],
        )
        old_pids = [worker.pid for worker, _, _ in workers.values()]
        victim_pid = victim.pid

        frame_read = threading.Event()
        original_recv = old.queue._reader._recv

        def observe_frame(size):
            if size == 4096:
                frame_read.set()
            return original_recv(size)

        old.queue._reader._recv = observe_frame
        self.prepare("old-preparation")
        self.prepare("partial")
        with ThreadPoolExecutor(max_workers=1) as executor:
            request = self.request(offset="half-frame", timeout=3)
            inference = executor.submit(self.broker.infer, "partial", request)
            self.assertTrue(frame_read.wait(2), "reader did not enter a partial frame")
            with self.assertRaises(TimeoutError):
                inference.result(timeout=4)
            self.assertFalse(self.broker.abandon("partial"))
            os.kill(victim_pid, signal.SIGKILL)
        self.wait_until(lambda: not self.manager._accepting)
        self.assertNotEqual(
            self.manager.load_model("timer_xl", [self.device]).code, 200
        )
        self.wait_until(
            lambda: self.manager._accepting and self.manager._runtime is not old,
            seconds=WORKER_STARTUP_TIMEOUT,
        )
        new = self.manager._runtime
        self.assertIsNot(new.queue, old.queue)
        self.assertFalse(old.receiver.is_alive())
        self.assert_exited(*old_pids)
        self.assertNotIn("partial", self.broker.admission.leases)
        self.assertTrue(new.controller.has_running_pools("chronos2"))
        self.assertTrue(new.controller.has_running_pools("sundial"))
        self.assertFalse(new.controller.requires_loaded_pool("timer_xl"))
        self.assertFalse(new.controller.has_running_pools("timer_xl"))
        with self.assertRaisesRegex(RuntimeError, "workers changed"):
            self.broker.infer("old-preparation", self.request())
        self.assertFalse(self.broker.abandon("old-preparation"))
        self.prepare("new")
        np.testing.assert_array_equal(
            self.broker.infer("new", self.request(offset=7)), np.full((1, 1, 2), 7)
        )
        self.assertFalse(self.broker.admission.leases)

    def scenario_idle(self):
        self.load("chronos2")
        old = self.manager._runtime
        victim, _, _ = next(iter(old.controller.pool_snapshot().values()))
        pid = victim.pid
        os.kill(pid, signal.SIGKILL)
        self.wait_until(
            lambda: self.manager._accepting and self.manager._runtime is not old,
            seconds=WORKER_STARTUP_TIMEOUT,
        )
        self.assert_exited(pid)
        current = self.manager._runtime
        self.prepare("ordinary-error")
        with self.assertRaisesRegex(Exception, "Invalid model option"):
            self.broker.infer("ordinary-error", self.request(offset="request-error"))
        self.assertIs(self.manager._runtime, current)
        self.assertTrue(self.manager._accepting)
        self.prepare("after-idle-fault")
        np.testing.assert_array_equal(
            self.broker.infer("after-idle-fault", self.request()), np.full((1, 1, 2), 4)
        )
        victim, _, _ = next(iter(current.controller.pool_snapshot().values()))
        pid = victim.pid
        with patch.object(self.manager, "_RECOVERY_DELAYS", (10, 10, 10)):
            os.kill(pid, signal.SIGKILL)
            self.wait_until(lambda: current.retired)
            self.manager.stop()
            self.manager.stop()
        self.assert_exited(pid)
        self.assertFalse(self.manager._accepting)
        self.assertFalse(self.manager._watchdog_thread.is_alive())
        self.assertIsNone(self.manager._candidate)
        self.assertIs(self.manager._runtime, current)


if __name__ == "__main__":
    case = {"half-frame": "scenario_half_frame", "idle": "scenario_idle"}[sys.argv[1]]
    result = unittest.TextTestRunner().run(unittest.TestSuite([RecoveryFixture(case)]))
    sys.exit(not result.wasSuccessful())
