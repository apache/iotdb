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
from dataclasses import dataclass
from typing import Any

import numpy as np
import torch

from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.util.atmoic_int import AtomicInt

logger = Logger()


class InferenceRequestState:
    WAITING = "waiting"
    RUNNING = "running"
    FINISHED = "finished"
    FAILED = "failed"


def _normalize_targets_for_batch(targets: torch.Tensor) -> torch.Tensor:
    if targets.ndim == 1:
        return targets.unsqueeze(0)
    return targets


@dataclass
class _CpuTensorPayload:
    values: np.ndarray


def _cpu_tensor_bytes(value):
    if isinstance(value, torch.Tensor):
        return value.numel() * value.element_size()
    if isinstance(value, dict):
        return sum(_cpu_tensor_bytes(x) for x in value.values())
    if isinstance(value, (list, tuple)):
        return sum(_cpu_tensor_bytes(x) for x in value)
    return 0


def _map_cpu_tensors(value, restore=False):
    if restore and isinstance(value, _CpuTensorPayload):
        return torch.from_numpy(value.values)
    if not restore and isinstance(value, torch.Tensor) and value.device.type == "cpu":
        try:
            return _CpuTensorPayload(value.detach().numpy().copy())
        except (TypeError, RuntimeError):
            # Preserve Torch transport for unsupported NumPy dtypes/layouts.
            return value
    if isinstance(value, dict):
        return {key: _map_cpu_tensors(item, restore) for key, item in value.items()}
    if isinstance(value, list):
        return [_map_cpu_tensors(item, restore) for item in value]
    if isinstance(value, tuple):
        return tuple(_map_cpu_tensors(item, restore) for item in value)
    return value


def _contains_tensor(value):
    if isinstance(value, torch.Tensor):
        return True
    if isinstance(value, dict):
        return any(_contains_tensor(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_tensor(item) for item in value)
    return False


@dataclass
class InferenceRequestTransfer:
    """CPU array snapshot that can cross a routing process without tensor rebuilds."""

    state: dict

    @classmethod
    def from_request(cls, request):
        if os.environ.get("AINODE_REQUEST_IPC", "torch") != "numpy":
            return request
        state = request.__getstate__()
        fields = ("model_inputs", "inputs", "output_tensor")
        if not state.get("_cpu_array_ipc") or any(
            _contains_tensor(state[name]) for name in fields
        ):
            # Keep the existing Torch/storage transport for large payloads and
            # unsupported NumPy dtypes/layouts, including mixed payloads.
            return request
        return cls(state)

    def into_request(self):
        request = InferenceRequest.__new__(InferenceRequest)
        request.__dict__.update(self.state)
        return request


class InferenceRequest:
    def __getstate__(self):
        state = self.__dict__.copy()
        fields = ("model_inputs", "inputs", "output_tensor")
        # Small inference payloads cost less to copy than to exchange multiple
        # Torch storage handles. Large payloads retain shared-memory transport.
        if (
            os.environ.get("AINODE_REQUEST_IPC", "torch") == "numpy"
            and sum(_cpu_tensor_bytes(state[name]) for name in fields) <= 262144
        ):
            for name in fields:
                state[name] = _map_cpu_tensors(state[name])
            state["_cpu_array_ipc"] = True
        return state

    def __setstate__(self, state):
        if state.pop("_cpu_array_ipc", False):
            for name in ("model_inputs", "inputs", "output_tensor"):
                state[name] = _map_cpu_tensors(state[name], restore=True)
        self.__dict__.update(state)

    def restore_cpu_payload(self):
        """Restore deferred CPU arrays only where the input tensors are consumed."""
        if self.__dict__.get("_cpu_array_ipc", False):
            self.__setstate__(self.__dict__.copy())
            self.__dict__.pop("_cpu_array_ipc", None)

    def __init__(
        self,
        req_id: str,
        model_id: str,
        inputs: torch.Tensor | None = None,
        output_length: int = 96,
        model_inputs: list[dict[str, Any]] | None = None,
        inference_attrs: dict[str, Any] | None = None,
        **infer_kwargs,
    ):
        self.deadline = infer_kwargs.pop("_deadline", None)
        self.model_inputs = self._init_model_inputs(inputs, model_inputs)

        if inputs is None:
            inputs = torch.stack(
                [
                    _normalize_targets_for_batch(data["targets"])
                    for data in self.model_inputs
                ],
                dim=0,
            )

        while inputs.ndim < 3:
            inputs = inputs.unsqueeze(0)

        self.req_id = req_id
        self.model_id = model_id
        self.inputs = inputs
        self.inference_attrs = dict(inference_attrs or {})
        self.inference_attrs.update(infer_kwargs)
        if "output_length" not in self.inference_attrs:
            self.inference_attrs["output_length"] = output_length
        self.infer_kwargs = self.inference_attrs
        self.output_length = int(
            self.inference_attrs.get("output_length", output_length)
        )

        self.batch_size = inputs.size(0)
        self.target_count = inputs.size(1)
        self.input_length = inputs.size(2)
        self.state = InferenceRequestState.WAITING
        self.cur_step_idx = 0  # Current write position in the output step index
        self.assigned_pool_id = -1  # The pool handling this request
        self.assigned_device_id = -1  # The device handling this request
        self.error: str | None = None

        # Preallocate output buffer [batch_size, target_count, output_length]
        self.output_tensor = torch.zeros(
            self.batch_size, self.target_count, self.output_length, device="cpu"
        )

    @staticmethod
    def _init_model_inputs(
        inputs: torch.Tensor | None, model_inputs: list[dict[str, Any]] | None
    ) -> list[dict[str, Any]]:
        if model_inputs is not None:
            if not model_inputs:
                raise ValueError("model_inputs must not be empty.")
            return model_inputs
        if inputs is None:
            raise ValueError("Either inputs or model_inputs must be provided.")

        while inputs.ndim < 3:
            inputs = inputs.unsqueeze(0)
        return [{"targets": inputs[i]} for i in range(inputs.size(0))]

    def expired(self):
        return self.deadline is not None and time.monotonic() >= self.deadline

    def mark_running(self):
        self.state = InferenceRequestState.RUNNING

    def mark_finished(self):
        self.state = InferenceRequestState.FINISHED

    def mark_failed(self, error: str):
        self.error = error
        self.state = InferenceRequestState.FAILED

    def is_finished(self) -> bool:
        return (
            self.state == InferenceRequestState.FINISHED
            or self.state == InferenceRequestState.FAILED
            or self.cur_step_idx >= self.output_length
        )

    def write_step_output(self, step_output: torch.Tensor):
        while step_output.ndim < 3:
            step_output = step_output.unsqueeze(0)

        batch_size, target_count, step_size = step_output.shape
        end_idx = self.cur_step_idx + step_size

        if end_idx > self.output_length:
            self.output_tensor[:, :, self.cur_step_idx :] = step_output[
                :, :, : self.output_length - self.cur_step_idx
            ]
            self.cur_step_idx = self.output_length
        else:
            self.output_tensor[:, :, self.cur_step_idx : end_idx] = step_output
            self.cur_step_idx = end_idx

        if self.is_finished():
            self.mark_finished()

    def get_final_output(self) -> torch.Tensor:
        return self.output_tensor[:, :, : self.cur_step_idx]


@dataclass
class InferenceResult:
    """Return only completion data; numpy uses in-band IPC, not Torch FD handles."""

    req_id: str
    output: np.ndarray | None = None
    error: str | None = None

    @classmethod
    def from_request(cls, request):
        output = (
            None
            if request.error is not None
            else request.get_final_output().detach().cpu().numpy().copy()
        )
        return cls(request.req_id, output, request.error)

    def get_final_output(self):
        if self.output is None:
            raise ValueError("Failed inference has no output")
        return torch.from_numpy(self.output)

    def get_rpc_output(self):
        """Keep the native CPU array for RPC encoding; preserve the Tensor API."""
        if (
            isinstance(self.output, np.ndarray)
            and self.output.dtype.isnative
            and self.output.dtype.kind in "biuf"
            and self.output.dtype.itemsize <= 8
        ):
            return self.output
        return self.get_final_output()


class InferenceRequestProxy:
    """
    Wrap the raw request for handling multiprocess processing.
    """

    def __init__(self, req_id: str):
        self.req_id = req_id
        self.result = None
        self.exception = None
        self._done = False
        self._counter: AtomicInt = None
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)

    def _complete(self, result=None, exception=None):
        with self._condition:
            if self._done:
                return False
            self.result = result
            self.exception = exception
            self._done = True
            if self._counter is not None:
                self._counter.decrement_and_get()
            self._condition.notify_all()
        return True

    def set_result(self, result: Any):
        return self._complete(result=result)

    def set_exception(self, exception: Exception):
        return self._complete(exception=exception)

    def set_counter(self, counter: AtomicInt):
        with self._lock:
            self._counter = counter

    def wait_for_result(self, deadline=None) -> Any:
        with self._condition:
            while not self._done:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    # The work still owns its admission slot and pool counter.
                    # Only a result or confirmed worker termination releases them.
                    raise TimeoutError("AINode inference deadline exceeded")
                self._condition.wait(remaining)
            if self.exception is not None:
                raise self.exception
            return self.result
