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

import multiprocessing as mp
import os
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

from iotdb.ainode.core.constant import TSStatusCode
from iotdb.ainode.core.manager.inference_manager import InferenceManager
from iotdb.ainode.core.rpc.process_frontend import (
    BackendBroker,
    LeaseRegistry,
    ProcessFrontendServer,
)


def _stop_with_blocked_cpu_inference():
    import torch

    from iotdb.ainode.core.inference.pipeline.basic_pipeline import ForecastPipeline
    from iotdb.ainode.core.util.serde import convert_tensor_to_tsblock
    from iotdb.thrift.ainode.ttypes import TForecastReq

    entered = threading.Event()
    blocked = threading.Event()

    class BlockedPipeline(ForecastPipeline):
        def forecast(self, inputs, **infer_kwargs):
            entered.set()
            blocked.wait()

    pipeline = BlockedPipeline.__new__(BlockedPipeline)
    pipeline.model_info = SimpleNamespace(model_id="blocked")
    manager_module = "iotdb.ainode.core.manager.inference_manager"
    with (
        patch(f"{manager_module}.ModelManager") as model_manager,
        patch("iotdb.ainode.core.inference.pool_controller.ModelManager"),
        patch(f"{manager_module}.load_pipeline", return_value=pipeline),
    ):
        model_manager.return_value.get_model_info.return_value.max_output_length = None
        manager = InferenceManager()
        try:
            response = manager.forecast(
                TForecastReq(
                    modelId="blocked",
                    inputData=convert_tensor_to_tsblock(torch.ones(1, 4)),
                    outputLength=1,
                    options={"_ain_timeout_ms": "1000"},
                )
            )
            if not entered.is_set():
                raise AssertionError(f"CPU pipeline never ran: {response.status}")
            if response.status.code != TSStatusCode.AINODE_INTERNAL_ERROR.value:
                raise AssertionError(f"Expected timeout: {response.status}")
            if manager._cpu_slot.acquire(blocking=False):
                raise AssertionError("Blocked inference released its CPU slot")
        finally:
            manager.stop()


class ProcessFrontendTest(unittest.TestCase):
    def test_global_capacity_and_exactly_once_completion(self):
        registry = LeaseRegistry(1)
        self.assertTrue(registry.acquire("a", 10))
        self.assertFalse(registry.acquire("b", 20))
        registry.transfer("a")
        self.assertFalse(registry.release("a"))
        registry.reap(10)
        self.assertFalse(registry.acquire("b", 20))
        self.assertTrue(registry.release("a", True))
        self.assertFalse(registry.release("a", True))
        self.assertTrue(registry.acquire("b", 20))
        registry.reap(20)
        self.assertTrue(registry.acquire("c", 30))

    def test_duplicate_submission_never_executes_twice(self):
        registry = LeaseRegistry(2)
        registry.acquire("a", 10)
        registry.transfer("a")
        with self.assertRaises(RuntimeError):
            registry.transfer("a")
        self.assertEqual(len(registry.leases), 1)

    def test_backend_timeout_retains_lease_until_physical_completion(self):
        broker = BackendBroker.__new__(BackendBroker)
        broker.admission = LeaseRegistry(1)

        def submit(runtime, model_id, deadline, make_request, cpu_args, release):
            self.release = release

            def wait():
                raise TimeoutError("caller timed out")

            return wait

        broker.manager = SimpleNamespace(
            _result_wrapper_lock=threading.RLock(),
            _runtime=None,
            _require_available=lambda: None,
            _submit_prepared=submit,
        )
        broker.admission.acquire("a", 10)
        with self.assertRaises(TimeoutError):
            broker.infer("a", SimpleNamespace(model_id="m", deadline=None))
        broker.abandon("a")
        broker.admission.reap(10)
        self.assertFalse(broker.admission.acquire("b", 20))
        self.release()
        self.assertTrue(broker.admission.acquire("b", 20))

    def test_cpu_fallback_timeout_retains_one_worker_and_admission(self):
        gate = threading.Event()
        released = threading.Event()
        broker = BackendBroker.__new__(BackendBroker)
        broker.admission = LeaseRegistry(1)
        release = broker.admission.release

        def release_and_signal(key, backend_done=False):
            result = release(key, backend_done)
            if backend_done:
                released.set()
            return result

        broker.admission.release = release_and_signal
        controller = SimpleNamespace(
            has_running_pools=lambda _: False, requires_loaded_pool=lambda _: False
        )
        manager = InferenceManager.__new__(InferenceManager)
        manager._accepting = True
        manager._result_wrapper_lock = threading.RLock()
        manager._runtime = SimpleNamespace(controller=controller, pending={})
        manager._cpu_slot = threading.BoundedSemaphore(1)
        manager._run_cpu = lambda *args: gate.wait(2)
        broker.manager = manager
        broker.admission.acquire("a", 10, manager._runtime)
        req = SimpleNamespace(
            model_id="m",
            restore_cpu_payload=lambda: None,
            inference_attrs={},
            model_inputs=[],
            output_length=1,
            deadline=time.monotonic() + 0.02,
        )
        try:
            with self.assertRaises(TimeoutError):
                broker.infer("a", req)
            self.assertFalse(broker.manager._cpu_slot.acquire(blocking=False))
            broker.abandon("a")
            self.assertFalse(broker.admission.acquire("b", 20))
        finally:
            gate.set()
        self.assertTrue(released.wait(timeout=3))
        self.assertTrue(broker.manager._cpu_slot.acquire(blocking=False))
        self.assertTrue(broker.admission.acquire("b", 20))

    def test_process_exits_after_shutdown_with_blocked_cpu_inference(self):
        process = mp.get_context("spawn").Process(
            target=_stop_with_blocked_cpu_inference
        )
        process.start()
        try:
            process.join(timeout=30)
            self.assertEqual(
                process.exitcode, 0, "AINode subprocess failed to exit cleanly"
            )
        finally:
            if process.is_alive():
                process.kill()
                process.join(timeout=5)
            if not process.is_alive():
                process.close()

    def test_external_stop_and_serve_finally_reap_frontend_after_kill(self):
        handler = MagicMock()
        server = ProcessFrontendServer(handler, 1)
        server.broker = MagicMock()
        server.listener = listener = MagicMock()
        server.server = broker_server = MagicMock()
        server.directory = directory = MagicMock()
        process = MagicMock(pid=123, exitcode=None)
        server.processes.append(process)

        killed = threading.Event()
        ready = threading.Event()
        process.kill.side_effect = killed.set

        def join(timeout):
            self.assertIn(process, server.processes)
            if killed.is_set():
                process.exitcode = -9

        process.join.side_effect = join
        with (
            patch.object(server, "_start"),
            patch.object(server, "_spawn", side_effect=ready.set),
            ThreadPoolExecutor(max_workers=1) as executor,
        ):
            serving = executor.submit(server.serve)
            try:
                self.assertTrue(ready.wait(timeout=5))
            finally:
                server.stop()
            serving.result(timeout=5)

        self.assertEqual(
            process.method_calls,
            [
                call.join(timeout=10),
                call.terminate(),
                call.join(timeout=5),
                call.kill(),
                call.join(timeout=5),
            ],
        )
        self.assertEqual(server.processes, [])
        server.broker.reap.assert_called_once_with(123)
        handler.begin_stop.assert_called_once_with()
        listener.close.assert_called_once_with()
        broker_server.stop_event.set.assert_called_once_with()
        broker_server.listener.close.assert_called_once_with()
        directory.cleanup.assert_called_once_with()

    def test_spawned_frontends_share_one_backend_and_restart_after_failure(self):
        self._spawn_case()

    def test_ipv6_frontends_keep_compact_protocol(self):
        self._spawn_case(host="::1", compressed=True)

    def test_frontends_preserve_mutual_tls_configuration(self):
        self._spawn_case(tls=True)

    def _spawn_case(self, host="127.0.0.1", compressed=False, tls=False):
        import ssl
        import subprocess
        import tempfile
        from pathlib import Path

        import numpy as np
        import torch
        from thrift.protocol import TBinaryProtocol, TCompactProtocol
        from thrift.transport import TSocket, TSSLSocket, TTransport

        from iotdb.ainode.core.config import AINodeDescriptor
        from iotdb.ainode.core.util.serde import (
            convert_tensor_to_tsblock,
            convert_tsblock_to_tensor,
        )
        from iotdb.thrift.ainode import IAINodeRPCService
        from iotdb.thrift.ainode.ttypes import TForecastReq
        from iotdb.thrift.common.ttypes import TSStatus

        config = AINodeDescriptor().get_config()
        previous = vars(config).copy()
        config.set_ain_rpc_port(0)
        config.set_ain_rpc_address(host)
        config.set_ain_thrift_compression_enabled(int(compressed))
        cert_directory = tempfile.TemporaryDirectory(prefix="ain-fp-tls-")
        cert = Path(cert_directory.name) / "cert.pem"
        key = Path(cert_directory.name) / "key.pem"
        if tls:
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-keyout",
                    str(key),
                    "-out",
                    str(cert),
                    "-days",
                    "1",
                    "-subj",
                    "/CN=localhost",
                    "-addext",
                    "subjectAltName=DNS:localhost,IP:127.0.0.1",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=True,
            )
            config.set_ain_internal_ssl_enabled(1)
            config.set_ain_thrift_ssl_cert_file(str(cert))
            config.set_ain_thrift_ssl_key_file(str(key))
        calls = []

        def infer(req, release):
            # This in-process stand-in consumes the input where a real model
            # worker would deserialize the request and restore CPU tensors.
            req.restore_cpu_payload()
            self.assertIs(req.inference_attrs["predict_batches_jointly"], False)
            calls.append(req.req_id)
            release()
            return req.inputs[:, :, : req.output_length] * int(
                req.inference_attrs["scale"]
            )

        manager = SimpleNamespace(
            _result_wrapper_lock=threading.RLock(),
            _runtime=None,
            _require_available=lambda: None,
            _max_output_length=lambda _: config.get_ain_inference_max_output_length(),
            _submit_prepared=lambda runtime, model, deadline, request, cpu, release: lambda: infer(
                request(), release
            ),
        )
        handler = SimpleNamespace(
            _inference_manager=manager,
            _ensure_model_is_registered=lambda _: TSStatus(code=200),
            stop=lambda: None,
        )
        server = ProcessFrontendServer(handler, 2)
        errors = []

        def serve():
            try:
                server.serve()
            except Exception as error:
                errors.append(str(error))

        thread = threading.Thread(target=serve, daemon=True)

        def forecast():
            port = server.listener.getsockname()[1]
            if tls:
                context = ssl.create_default_context(cafile=str(cert))
                context.check_hostname = False
                context.load_cert_chain(str(cert), str(key))
                socket = TSSLSocket.TSSLSocket(host, port, ssl_context=context)
            else:
                socket = TSocket.TSocket(host, port)
            socket.setTimeout(10000)
            transport = TTransport.TFramedTransport(socket)
            transport.open()
            try:
                reply = IAINodeRPCService.Client(
                    (
                        TCompactProtocol.TCompactProtocol
                        if compressed
                        else TBinaryProtocol.TBinaryProtocol
                    )(transport)
                ).forecast(
                    TForecastReq(
                        modelId="m",
                        inputData=convert_tensor_to_tsblock(
                            torch.arange(4, dtype=torch.float32).reshape(1, 4)
                        ),
                        outputLength=2,
                        options={"predict_batches_jointly": "false", "scale": "2"},
                    )
                )
                self.assertEqual(reply.status.code, 200, reply.status)
                np.testing.assert_allclose(
                    convert_tsblock_to_tensor(reply.forecastResult[0]).numpy(),
                    [[[0, 2]]],
                )
            finally:
                transport.close()

        try:
            with patch.dict(
                os.environ, AINODE_REQUEST_IPC="numpy", AINODE_RESULT_CODEC="numpy"
            ):
                thread.start()
                deadline = time.monotonic() + 70
                while len(server.processes) < 2 or not all(
                    p.is_alive() for p in server.processes
                ):
                    if errors or time.monotonic() > deadline:
                        self.fail(str(errors))
                    time.sleep(0.1)
                with ThreadPoolExecutor(max_workers=8) as pool:
                    list(pool.map(lambda _: forecast(), range(16)))
                old = server.processes[0].pid
                server.processes[0].terminate()
                while any(p.pid == old for p in server.processes):
                    if errors or time.monotonic() > deadline:
                        self.fail(str(errors))
                    time.sleep(0.1)
                forecast()
                self.assertFalse(server.broker.admission.leases)
                self.assertEqual(len(calls), 17)
        finally:
            server.stop()
            thread.join(timeout=30)
            vars(config).clear()
            vars(config).update(previous)
            cert_directory.cleanup()
        self.assertFalse(errors, errors)


if __name__ == "__main__":
    unittest.main()
