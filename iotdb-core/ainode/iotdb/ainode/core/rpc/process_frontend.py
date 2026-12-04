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


"""Opt-in CPU frontend processes with one authoritative model/backend owner."""
import functools
import multiprocessing as mp
import os
import socket
import tempfile
import threading
import time
from multiprocessing.managers import BaseManager

import numpy as np
import torch

from iotdb.ainode.core.config import AINodeDescriptor
from iotdb.ainode.core.constant import TSStatusCode
from iotdb.ainode.core.exception import InferenceModelInternalException
from iotdb.ainode.core.inference.inference_request import InferenceRequestTransfer
from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.manager.inference_manager import InferenceManager
from iotdb.ainode.core.rpc.status import get_status
from iotdb.thrift.ainode.ttypes import TForecastResp, TInferenceResp

logger = Logger()


class LeaseRegistry:
    """Exactly-once admission; frontend death never releases running backend work."""

    def __init__(self, capacity):
        self.capacity = capacity
        self.lock = threading.RLock()
        self.leases = {}

    def acquire(self, key, owner, runtime=None):
        with self.lock:
            if key in self.leases or len(self.leases) >= self.capacity:
                return False
            self.leases[key] = (owner, False, runtime)
            return True

    def transfer(self, key, runtime=None):
        with self.lock:
            lease = self.leases.get(key)
            if lease is None:
                raise RuntimeError("Unknown backend admission lease")
            owner, active, admitted_runtime = lease
            if active:
                raise RuntimeError("Duplicate backend submission")
            if admitted_runtime is not runtime:
                raise RuntimeError("AINode workers changed; retry inference")
            self.leases[key] = (owner, True, runtime)

    def release(self, key, backend_done=False):
        with self.lock:
            lease = self.leases.get(key)
            if lease is not None and (not lease[1] or backend_done):
                self.leases.pop(key)
                return True
            return False

    def reap(self, owner):
        with self.lock:
            for key, (pid, active, _) in list(self.leases.items()):
                if pid == owner and not active:
                    self.leases.pop(key)


def _arrays(value):
    if isinstance(value, torch.Tensor):
        return value.detach().cpu().numpy()
    if isinstance(value, list):
        return [_arrays(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_arrays(item) for item in value)
    return value


class BackendBroker:
    def __init__(self, handler):
        self.handler = handler
        self.manager = handler._inference_manager
        config = AINodeDescriptor().get_config()
        self.admission = LeaseRegistry(config.get_ain_inference_max_inflight())
        self.max_clients = config.get_ain_rpc_max_concurrent_client_num()
        self.connections = {}
        self.lock = threading.RLock()

    def prepare(self, model_id, key, owner):
        status = self.handler._ensure_model_is_registered(model_id)
        if status.code != 200:
            return status, False, None
        with self.manager._result_wrapper_lock:
            try:
                self.manager._require_available()
            except InferenceModelInternalException as error:
                return (
                    get_status(TSStatusCode.AINODE_INTERNAL_ERROR, str(error)),
                    False,
                    None,
                )
            limit = self.manager._max_output_length(model_id)
            admitted = self.admission.acquire(key, owner, self.manager._runtime)
            return status, admitted, limit

    def abandon(self, key):
        return self.admission.release(key)

    def infer(self, key, request):
        if isinstance(request, InferenceRequestTransfer):
            request = request.into_request()

        def cpu_args():
            request.restore_cpu_payload()
            attrs = {
                key: value
                for key, value in request.inference_attrs.items()
                if key != "output_length"
            }
            return request.model_id, request.model_inputs, request.output_length, attrs

        with self.manager._result_wrapper_lock:
            runtime = self.manager._runtime
            try:
                self.manager._require_available()
                model_id = request.model_id
                deadline = request.deadline
                self.admission.transfer(key, runtime)
            except BaseException:
                self.admission.release(key)
                raise
            wait = self.manager._submit_prepared(
                runtime,
                model_id,
                deadline,
                lambda: request,
                cpu_args,
                functools.partial(self.admission.release, key, backend_done=True),
            )
        return _arrays(wait())

    def call(self, name, args, kwargs):
        if name.startswith("_") or name in (
            "forecast",
            "inference",
            "begin_stop",
            "stop",
        ):
            raise ValueError("Unsupported management method")
        return getattr(self.handler, name)(*args, **kwargs)

    def connection(self, owner, opening):
        with self.lock:
            count = self.connections.get(owner, 0)
            if opening:
                if sum(self.connections.values()) >= self.max_clients:
                    return False
                self.connections[owner] = count + 1
            elif count:
                self.connections[owner] = count - 1
            return True

    def reap(self, owner):
        self.admission.reap(owner)
        with self.lock:
            self.connections.pop(owner, None)


class _BrokerManager(BaseManager):
    pass


class _Admission:
    def __init__(self, broker):
        self.broker = broker
        self.local = threading.local()

    def prepare(self, model_id):
        key = os.urandom(16).hex()
        self.local.key = key
        self.local.claimed = False
        status, admitted, limit = self.broker.prepare(model_id, key, os.getpid())
        self.local.admitted = admitted
        self.local.output_length_limit = limit
        return status

    def acquire(self, blocking=False):
        self.local.claimed = True
        return self.local.admitted

    @property
    def release(self):
        return functools.partial(self.broker.abandon, self.local.key)


class FrontendInferenceManager(InferenceManager):
    def __init__(self, broker):
        self._accepting = True
        self._inflight_slots = _Admission(broker)
        self._broker = broker

    def _admit(self):
        self._require_available()
        if not self._inflight_slots.acquire():
            raise InferenceModelInternalException(
                "AINode inference capacity is full; retry with backoff"
            )
        return None

    def _max_output_length(self, model_id: str) -> int:
        return self._inflight_slots.local.output_length_limit

    def _execute_prepared(
        self, runtime, model_id, deadline, make_request, cpu_args, release
    ):
        key = self._inflight_slots.local.key
        try:
            if time.monotonic() >= deadline:
                raise TimeoutError("AINode inference deadline exceeded")
            return self._broker.infer(
                key, InferenceRequestTransfer.from_request(make_request())
            )
        except BaseException:
            try:
                release()
            except Exception:
                pass
            raise

    def begin_stop(self):
        self._accepting = False

    def stop(self):
        self.begin_stop()


class _FrontendHandler:
    def __init__(self, broker):
        self.broker = broker
        self.manager = FrontendInferenceManager(broker)

    def _run(self, name, req, response):
        admission = self.manager._inflight_slots
        status = admission.prepare(req.modelId)
        if status.code != 200:
            return response(status, b"" if name == "forecast" else [])
        try:
            return getattr(self.manager, name)(req)
        finally:
            if not admission.local.claimed:
                admission.release()

    def forecast(self, req):
        return self._run("forecast", req, TForecastResp)

    def inference(self, req):
        return self._run("inference", req, TInferenceResp)

    def stop(self):
        self.manager.stop()

    def begin_stop(self):
        self.manager.begin_stop()

    def __getattr__(self, name):
        return lambda *args, **kwargs: self.broker.call(name, args, kwargs)


class _ConnectionSlots:
    def __init__(self, broker):
        self.broker = broker

    def acquire(self, blocking=False):
        return self.broker.connection(os.getpid(), True)

    def release(self):
        return self.broker.connection(os.getpid(), False)


def _frontend_main(listener, address, authkey, stop_event, ready, config_snapshot):
    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    os.environ["AINODE_FRONTEND_PROCESSES"] = "0"
    if stop_event.is_set():
        return
    torch.set_num_threads(1)
    vars(AINodeDescriptor().get_config()).update(config_snapshot)
    from iotdb.ainode.core.rpc.service import AINodeRPCService

    _BrokerManager.register("backend")
    connection = _BrokerManager(address=address, authkey=authkey)
    connection.connect()
    broker = connection.backend()
    service = AINodeRPCService(_FrontendHandler(broker))

    def shutdown():
        stop_event.wait()
        service.stop()

    threading.Thread(target=shutdown, daemon=True).start()
    if torch.cuda.is_initialized():
        raise RuntimeError("Frontend initialized CUDA")
    ready.set()
    service.serve_inherited(listener, _ConnectionSlots(broker))
    if service.exit_code:
        raise RuntimeError("Frontend RPC server failed")


class _StopSignal:
    """A killed waiter cannot poison this lock-free, monotonic shared flag."""

    def __init__(self, context):
        self.flag = context.RawValue("b", False)

    def set(self):
        self.flag.value = True

    def is_set(self):
        return bool(self.flag.value)

    def wait(self, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self.is_set():
            if deadline is not None and time.monotonic() >= deadline:
                return False
            time.sleep(0.02)
        return True


class ProcessFrontendServer:
    def __init__(self, handler, count):
        if not 1 <= count <= 8:
            raise ValueError("AINODE_FRONTEND_PROCESSES must be 1..8")
        self.handler = handler
        self.count = count
        self.context = mp.get_context("spawn")
        self.stopped = _StopSignal(self.context)
        self._lifecycle_lock = threading.Lock()
        self.processes = []
        self.listener = None
        self.server = None
        self.directory = None
        self.broker = BackendBroker(handler)
        self.restart_times = []

    def _spawn(self):
        with self._lifecycle_lock:
            if self.stopped.is_set():
                return
            ready = _StopSignal(self.context)
            process = self.context.Process(
                target=_frontend_main,
                args=(
                    self.listener,
                    self.address,
                    self.authkey,
                    self.stopped,
                    ready,
                    self.config_snapshot,
                ),
                name="ainode-frontend",
            )
            process.start()
            self.processes.append(process)
        deadline = time.monotonic() + 60
        while not ready.is_set():
            if self.stopped.wait(0.05):
                return
            with self._lifecycle_lock:
                if self.stopped.is_set():
                    return
                if not process.is_alive() or time.monotonic() >= deadline:
                    raise RuntimeError("Frontend did not become ready")

    def _start(self):
        config = AINodeDescriptor().get_config()
        self.directory = tempfile.TemporaryDirectory(prefix="ain-fp-")
        self.address = os.path.join(self.directory.name, "broker")
        self.authkey = os.urandom(32)
        _BrokerManager.register(
            "backend",
            callable=lambda: self.broker,
            exposed=("prepare", "abandon", "infer", "call", "connection"),
        )
        manager = _BrokerManager(address=self.address, authkey=self.authkey)
        self.server = manager.get_server()
        self.config_snapshot = vars(config).copy()
        family, kind, protocol, _, endpoint = socket.getaddrinfo(
            config.get_ain_rpc_address(),
            config.get_ain_rpc_port(),
            type=socket.SOCK_STREAM,
            flags=socket.AI_PASSIVE,
        )[0]
        self.listener = socket.socket(family, kind, protocol)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(endpoint)
        self.listener.listen(256)
        broker_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        broker_thread.start()
        while not hasattr(self.server, "stop_event") and broker_thread.is_alive():
            time.sleep(0.01)

    def serve(self):
        try:
            with self._lifecycle_lock:
                if self.stopped.is_set():
                    return
                self._start()
            for _ in range(self.count):
                self._spawn()
            while not self.stopped.wait(0.2):
                with self._lifecycle_lock:
                    processes = self.processes.copy()
                for process in processes:
                    with self._lifecycle_lock:
                        if self.stopped.is_set():
                            return
                        if process.is_alive():
                            continue
                        process.join()
                        self.processes.remove(process)
                        self.broker.reap(process.pid)
                    now = time.monotonic()
                    self.restart_times = [t for t in self.restart_times if now - t < 60]
                    if len(self.restart_times) >= 3:
                        self.handler.stop()
                        raise RuntimeError(
                            "Repeated frontend failure; refusing new work"
                        )
                    self.restart_times.append(now)
                    logger.warning(f"Restarting failed CPU frontend {process.pid}")
                    self._spawn()
        finally:
            self.stop()

    def stop(self):
        with self._lifecycle_lock:
            if not self.stopped.is_set():
                begin_stop = getattr(self.handler, "begin_stop", None)
                if begin_stop is not None:
                    begin_stop()
                self.stopped.set()
            if self.listener is not None:
                self.listener.close()
                self.listener = None
            for process in self.processes.copy():
                process.join(timeout=10)
                for signal in (process.terminate, process.kill):
                    if process.exitcode is not None:
                        break
                    try:
                        signal()
                    except OSError as error:
                        logger.error(
                            f"Could not signal CPU frontend {process.pid}: {error}"
                        )
                    process.join(timeout=5)
                if process.exitcode is None:
                    logger.error(
                        f"Could not confirm exit of CPU frontend {process.pid}"
                    )
                    continue
                self.broker.reap(process.pid)
                self.processes.remove(process)
            if self.server is not None:
                if hasattr(self.server, "stop_event"):
                    self.server.stop_event.set()
                self.server.listener.close()
                self.server = None
            if self.directory is not None:
                self.directory.cleanup()
                self.directory = None
