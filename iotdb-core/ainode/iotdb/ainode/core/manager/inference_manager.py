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
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import numpy as np
import torch
import torch.multiprocessing as mp

from iotdb.ainode.core.config import AINodeDescriptor
from iotdb.ainode.core.constant import TSStatusCode
from iotdb.ainode.core.exception import (
    InferenceModelInternalException,
    NumericalRangeException,
)
from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceRequestProxy,
    InferenceResult,
)
from iotdb.ainode.core.inference.pipeline.basic_pipeline import (
    ChatPipeline,
    ClassificationPipeline,
    ForecastPipeline,
)
from iotdb.ainode.core.inference.pipeline.pipeline_loader import load_pipeline
from iotdb.ainode.core.inference.pool_controller import PoolController
from iotdb.ainode.core.inference.utils import generate_req_id, parse_boolean_option
from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.manager.device_manager import DeviceManager
from iotdb.ainode.core.manager.model_manager import ModelManager
from iotdb.ainode.core.rpc.status import get_status
from iotdb.ainode.core.util.serde import (
    convert_tensor_to_tsblock,
    convert_tsblock_to_tensor,
)
from iotdb.thrift.ainode.ttypes import (
    TForecastReq,
    TForecastResp,
    TInferenceReq,
    TInferenceResp,
    TShowLoadedModelsResp,
)
from iotdb.thrift.common.ttypes import TSStatus

logger = Logger()


class _PoolRuntime:
    def __init__(self):
        self.queue = mp.get_context("spawn").Queue()
        self.controller = PoolController(self.queue)
        self.pending = {}
        self.fault = None
        self.receiver = None
        self.retired = False


class InferenceManager:
    _RECOVERY_DELAYS = (0.25, 1, 4)
    _RECOVERY_WINDOW = 60
    _START_TIMEOUT = 300
    _RETIRE_TIMEOUT = 8

    def __init__(self):
        self._model_manager = ModelManager()
        self._backend = DeviceManager()
        self._result_wrapper_lock = threading.RLock()

        config = AINodeDescriptor().get_config()
        self._inflight_slots = threading.BoundedSemaphore(
            config.get_ain_inference_max_inflight()
        )
        self._accepting = True
        # Legacy CPU fallback has one physical worker and no waiting queue.
        self._cpu_slot = threading.BoundedSemaphore(1)
        self._cpu_executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="ainode-cpu"
        )
        self._stopping = threading.Event()
        self._wake_watchdog = threading.Event()
        self._failed = False
        self._cpu_executor_closed = False
        self._candidate = None
        self._restart_times = deque()
        self._runtime = self._new_runtime()
        self._watchdog_thread = threading.Thread(
            target=self._watch_workers, daemon=True
        )
        self._watchdog_thread.start()

    def _new_runtime(self):
        runtime = _PoolRuntime()
        runtime.receiver = threading.Thread(
            target=self._handle_results, args=(runtime,), daemon=True
        )
        runtime.receiver.start()
        return runtime

    def _require_available(self, runtime=None):
        if not self._accepting:
            raise InferenceModelInternalException("AINode inference is unavailable")
        if runtime is not None and runtime is not self._runtime:
            raise InferenceModelInternalException(
                "AINode workers changed; retry inference"
            )

    def load_model(
        self, existing_model_id: str, device_id_list: list[torch.device]
    ) -> TSStatus:
        """
        Load a model to specified devices.
        Args:
            existing_model_id (str): The ID of the model to be loaded.
            device_id_list (list[torch.device]): List of device IDs to load the model onto.
        Returns:
            TSStatus: The status of the load model operation.
        """
        # Preserve command order even if a preceding UNLOAD is still queued.
        # Idempotence is checked by the serialized lifecycle worker.
        with self._result_wrapper_lock:
            try:
                self._require_available()
                self._runtime.controller.load_model(existing_model_id, device_id_list)
            except InferenceModelInternalException as error:
                return get_status(TSStatusCode.LOAD_MODEL_ERROR, str(error))
        return TSStatus(
            code=TSStatusCode.SUCCESS_STATUS.value,
            message='Successfully submitted load model task, please use "SHOW LOADED MODELS" to check progress.',
        )

    def unload_model(
        self, model_id: str, device_id_list: list[torch.device]
    ) -> TSStatus:
        with self._result_wrapper_lock:
            try:
                self._require_available()
                self._runtime.controller.unload_model(model_id, device_id_list)
            except InferenceModelInternalException as error:
                return get_status(TSStatusCode.UNLOAD_MODEL_ERROR, str(error))
        return TSStatus(
            code=TSStatusCode.SUCCESS_STATUS.value,
            message='Successfully submitted unload model task, please use "SHOW LOADED MODELS" to check progress.',
        )

    def show_loaded_models(
        self, device_id_list: list[torch.device]
    ) -> TShowLoadedModelsResp:
        with self._result_wrapper_lock:
            if not self._accepting:
                return TShowLoadedModelsResp(
                    status=get_status(
                        TSStatusCode.AINODE_INTERNAL_ERROR,
                        "AINode inference is unavailable",
                    )
                )
            return TShowLoadedModelsResp(
                status=get_status(TSStatusCode.SUCCESS_STATUS),
                deviceLoadedModelsMap=self._runtime.controller.show_loaded_models(
                    device_id_list or self._backend.available_devices_with_cpu()
                ),
            )

    def _finish_request(self, runtime, req_id, output=None, error=None, retiring=False):
        with self._result_wrapper_lock:
            if not retiring and (runtime is not self._runtime or not self._accepting):
                return
            entry = runtime.pending.pop(req_id, None)
        if entry is None:
            return
        _, proxy, release = entry
        try:
            if error is not None:
                proxy.set_exception(InferenceModelInternalException(str(error)))
            else:
                proxy.set_result(output)
        finally:
            release()

    def _record_fault(self, runtime, error):
        with self._result_wrapper_lock:
            if runtime.retired or self._stopping.is_set() or runtime.fault is not None:
                return
            runtime.fault = str(error)
            runtime.controller.begin_stop()
            if runtime is self._runtime:
                self._accepting = False
            self._wake_watchdog.set()

    def _check_workers(self):
        with self._result_wrapper_lock:
            if not self._accepting:
                return
            runtime = self._runtime
            fault = runtime.controller.worker_fault()
            grace = (
                AINodeDescriptor().get_config().get_ain_inference_timeout_grace_ms()
                / 1000
            )
            now = time.monotonic()
            if fault is None and any(
                request.deadline is not None and now > request.deadline + grace
                for request, _, _ in runtime.pending.values()
            ):
                fault = "Inference worker exceeded its deadline and grace period"
            if fault is not None:
                self._record_fault(runtime, fault)

    def _retire_runtime(self, runtime, reason):
        if runtime.retired:
            return
        deadline = time.monotonic() + self._RETIRE_TIMEOUT
        runtime.controller.stop(deadline)
        runtime.queue._writer.close()
        runtime.receiver.join(max(0, deadline - time.monotonic()))
        if runtime.receiver.is_alive():
            raise RuntimeError("Inference result receiver did not exit")
        runtime.queue._reader.close()
        runtime.queue.close()
        for req_id in list(runtime.pending):
            self._finish_request(runtime, req_id, error=reason, retiring=True)
        runtime.retired = True

    def _recover(self, old):
        logger.error(f"Inference workers unavailable: {old.fault}")
        desired, managed = old.controller.desired_residency()
        self._retire_runtime(old, old.fault)
        for attempt, delay in enumerate(self._RECOVERY_DELAYS, start=1):
            if self._stopping.wait(delay):
                return
            now = time.monotonic()
            while (
                self._restart_times
                and now - self._restart_times[0] >= self._RECOVERY_WINDOW
            ):
                self._restart_times.popleft()
            if len(self._restart_times) >= len(self._RECOVERY_DELAYS):
                break
            self._restart_times.append(now)
            with self._result_wrapper_lock:
                if self._stopping.is_set():
                    return
                self._candidate = candidate = self._new_runtime()
            try:
                candidate.controller.restore_residency(
                    desired, managed, time.monotonic() + self._START_TIMEOUT
                )
                with self._result_wrapper_lock:
                    if self._stopping.is_set():
                        return
                    fault = candidate.fault or candidate.controller.worker_fault()
                    if fault is not None:
                        raise RuntimeError(fault)
                    self._runtime = candidate
                    self._candidate = None
                    self._accepting = True
                logger.info(f"Inference workers restored on attempt {attempt}")
                return
            except Exception as error:
                logger.error(
                    f"Inference worker recovery attempt {attempt} failed: {error}"
                )
                self._retire_runtime(candidate, str(error))
                with self._result_wrapper_lock:
                    self._candidate = None
        if not self._stopping.is_set():
            raise RuntimeError("Inference worker recovery budget exhausted")

    def _watch_workers(self):
        while not self._stopping.is_set():
            self._wake_watchdog.wait(0.1)
            self._wake_watchdog.clear()
            try:
                if not self._failed and not self._stopping.is_set():
                    self._check_workers()
                    if self._runtime.fault is not None:
                        self._recover(self._runtime)
            except Exception as error:
                with self._result_wrapper_lock:
                    self._accepting = False
                    self._failed = True
                logger.error(f"Inference workers remain unavailable: {error}")
        for runtime in (self._runtime, self._candidate):
            if runtime is not None:
                try:
                    self._retire_runtime(runtime, "AINode is stopping")
                except Exception as error:
                    logger.error(
                        f"Inference shutdown could not confirm cleanup: {error}"
                    )

    def _handle_results(self, runtime):
        while True:
            try:
                infer_req = runtime.queue.get()
            except Exception as error:
                if not runtime.controller.stopping:
                    self._record_fault(
                        runtime, f"Inference result channel failed: {error}"
                    )
                return
            try:
                if isinstance(infer_req, tuple):
                    runtime.controller.mark_ready(*infer_req)
                    continue
                output = (
                    None
                    if infer_req.error is not None
                    else (
                        infer_req.get_rpc_output()
                        if os.environ.get("AINODE_RESULT_FORMAT") == "numpy"
                        and isinstance(infer_req, InferenceResult)
                        else infer_req.get_final_output()
                    )
                )
                self._finish_request(runtime, infer_req.req_id, output, infer_req.error)
            except Exception as error:
                self._record_fault(runtime, f"Invalid inference result: {error}")
                return

    def _admit(self):
        with self._result_wrapper_lock:
            self._require_available()
            if not self._inflight_slots.acquire(blocking=False):
                raise InferenceModelInternalException(
                    "AINode inference capacity is full; retry with backoff"
                )
            return self._runtime

    def _submit_prepared(
        self, runtime, model_id, deadline, make_request, cpu_args, release
    ):
        """Submit under the admission lock, returning a wait callable for use outside it."""
        owns_release = True
        try:
            self._require_available(runtime)
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("AINode inference deadline exceeded")
            controller = runtime.controller
            if controller.has_running_pools(model_id):
                request = make_request()
                proxy = InferenceRequestProxy(request.req_id)
                if request.req_id in runtime.pending:
                    raise RuntimeError("Duplicate inference request ID")
                runtime.pending[request.req_id] = (request, proxy, release)
                try:
                    controller.add_request(request, proxy)
                except BaseException:
                    runtime.pending.pop(request.req_id)
                    proxy.set_exception(
                        InferenceModelInternalException("Inference dispatch failed")
                    )
                    raise
                owns_release = False
                return partial(proxy.wait_for_result, deadline)
            if controller.requires_loaded_pool(model_id):
                raise InferenceModelInternalException(
                    "Model is not ready; LOAD MODEL and check SHOW LOADED MODELS"
                )
            if not self._cpu_slot.acquire(blocking=False):
                raise InferenceModelInternalException("CPU inference worker is busy")
            try:
                future = self._cpu_executor.submit(lambda: self._run_cpu(*cpu_args()))
            except BaseException:
                self._cpu_slot.release()
                raise

            def release_cpu(_):
                self._cpu_slot.release()
                release()

            owns_release = False
            future.add_done_callback(release_cpu)
            return lambda: future.result(
                timeout=(
                    None if deadline is None else max(0, deadline - time.monotonic())
                )
            )
        finally:
            if owns_release:
                release()

    def _execute_prepared(
        self, runtime, model_id, deadline, make_request, cpu_args, release
    ):
        with self._result_wrapper_lock:
            wait = self._submit_prepared(
                runtime, model_id, deadline, make_request, cpu_args, release
            )
        return wait()

    def _run_cpu(self, model_id, model_inputs, output_length, inference_attrs):
        model_info = self._model_manager.get_model_info(model_id)
        pipeline = load_pipeline(model_info, device=self._backend.torch_device("cpu"))
        options = {"output_length": output_length, **inference_attrs}
        inputs = pipeline.preprocess(model_inputs, **options)
        if isinstance(pipeline, ForecastPipeline):
            outputs = pipeline.forecast(inputs, **options)
        elif isinstance(pipeline, ClassificationPipeline):
            outputs = pipeline.classify(inputs, **options)
        elif isinstance(pipeline, ChatPipeline):
            outputs = pipeline.chat(inputs, **options)
        else:
            raise ValueError("Unsupported pipeline type")
        return pipeline.postprocess(outputs, **options)

    def _max_output_length(self, model_id: str) -> int:
        """AINode's output_length limit, lowered to the model's own limit if it has one.

        The check runs before a request reaches an inference pool, where a failing
        request would stop the pool.
        """
        max_output_length = (
            AINodeDescriptor().get_config().get_ain_inference_max_output_length()
        )
        if self._model_manager.is_model_registered(model_id):
            model_limit = self._model_manager.get_model_info(model_id).max_output_length
            if model_limit is not None:
                max_output_length = min(max_output_length, model_limit)
        return max_output_length

    def _run_forecast(
        self,
        req,
        data_getter,
        extract_attrs,
        resp_cls,
        single_batch: bool,
    ):
        model_id = req.modelId
        owns_slot = False
        try:
            runtime = self._admit()
            owns_slot = True
            release_slot = self._inflight_slots.release
            started = time.monotonic()
            raw = data_getter(req)
            inputs = convert_tsblock_to_tensor(raw)

            inference_attrs = extract_attrs(req)
            config = AINodeDescriptor().get_config()
            configured_timeout = config.get_ain_inference_timeout_ms()
            timeout_ms = min(
                configured_timeout,
                int(inference_attrs.pop("_ain_timeout_ms", configured_timeout)),
            )
            if timeout_ms <= 0:
                raise TimeoutError("AINode inference deadline exceeded")
            deadline = started + timeout_ms / 1000
            output_length = int(inference_attrs.pop("output_length", 96))
            max_output_length = self._max_output_length(model_id)
            if not 1 <= output_length <= max_output_length:
                raise NumericalRangeException(
                    "output_length", output_length, 1, max_output_length
                )

            if "predict_batches_jointly" in inference_attrs:
                inference_attrs["predict_batches_jointly"] = parse_boolean_option(
                    "predict_batches_jointly",
                    inference_attrs["predict_batches_jointly"],
                )
            model_inputs_list = [{"targets": targets} for targets in inputs]

            def make_request():
                return InferenceRequest(
                    req_id=generate_req_id(),
                    model_id=model_id,
                    inputs=(
                        inputs if os.environ.get("AINODE_REUSE_INPUTS") == "1" else None
                    ),
                    model_inputs=model_inputs_list,
                    output_length=output_length,
                    inference_attrs={"output_length": output_length, **inference_attrs},
                    _deadline=deadline,
                )

            owns_slot = False
            outputs = self._execute_prepared(
                runtime,
                model_id,
                deadline,
                make_request,
                lambda: (model_id, model_inputs_list, output_length, inference_attrs),
                release_slot,
            )
            if time.monotonic() >= deadline:
                raise TimeoutError("AINode inference deadline exceeded")

            resp_list = [
                convert_tensor_to_tsblock(
                    output.astype(np.float64, copy=False)
                    if isinstance(output, np.ndarray)
                    else output.to(dtype=torch.float64)
                )
                for output in outputs
            ]

            return resp_cls(
                get_status(TSStatusCode.SUCCESS_STATUS),
                [resp_list[0]] if single_batch else resp_list,
            )

        except Exception as e:
            logger.error(e)
            status = get_status(TSStatusCode.AINODE_INTERNAL_ERROR, str(e))
            return resp_cls(status, [])
        finally:
            if owns_slot:
                release_slot()

    def forecast(self, req: TForecastReq):
        return self._run_forecast(
            req,
            data_getter=lambda r: r.inputData,
            extract_attrs=lambda r: {
                **(r.options or {}),
                "output_length": r.outputLength,
            },
            resp_cls=TForecastResp,
            single_batch=True,
        )

    def inference(self, req: TInferenceReq):
        return self._run_forecast(
            req,
            data_getter=lambda r: r.dataset,
            extract_attrs=lambda r: {
                "output_length": (
                    96
                    if r.inferenceAttributes is None
                    else int(r.inferenceAttributes.get("outputLength", 96))
                ),
                **{
                    key: value
                    for key, value in (r.inferenceAttributes or {}).items()
                    if key != "outputLength"
                },
            },
            resp_cls=TInferenceResp,
            single_batch=False,
        )

    def begin_stop(self):
        with self._result_wrapper_lock:
            self._accepting = False
            for runtime in (self._runtime, self._candidate):
                if runtime is not None and not runtime.retired:
                    runtime.controller.begin_stop()
            self._stopping.set()
            self._wake_watchdog.set()

    def stop(self):
        self.begin_stop()
        self._watchdog_thread.join(timeout=2 * self._RETIRE_TIMEOUT + 1)
        if self._watchdog_thread.is_alive():
            logger.error("Inference shutdown timed out")
        with self._result_wrapper_lock:
            if self._cpu_executor_closed:
                return
            self._cpu_executor_closed = True
        self._cpu_executor.shutdown(wait=False, cancel_futures=True)
