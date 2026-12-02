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

import random
import time
import traceback
from collections import defaultdict
from enum import Enum
from typing import Any

import numpy as np
import torch
import torch.multiprocessing as mp

from iotdb.ainode.core.config import AINodeDescriptor
from iotdb.ainode.core.constant import INFERENCE_LOG_FILE_NAME_PREFIX_TEMPLATE
from iotdb.ainode.core.inference.batcher.basic_batcher import BasicBatcher
from iotdb.ainode.core.inference.batcher.bounded_request_batcher import (
    BoundedRequestBatcher,
)
from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceResult,
)
from iotdb.ainode.core.inference.pipeline.basic_pipeline import (
    ChatPipeline,
    ClassificationPipeline,
    ForecastPipeline,
)
from iotdb.ainode.core.inference.pipeline.pipeline_loader import load_pipeline
from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.manager.device_manager import DeviceManager
from iotdb.ainode.core.model.model_storage import ModelInfo


class PoolState(Enum):
    INITIALIZING = "INITIALIZING"
    RUNNING = "RUNNING"
    DRAINING = "DRAINING"
    STOPPING = "STOPPING"
    FAILED = "FAILED"


class _WorkerStopFlag:
    def __init__(self):
        self._value = mp.get_context("spawn").RawValue("b", False)

    def is_set(self):
        return bool(self._value.value)

    def set(self):
        self._value.value = True


class InferenceRequestPool(mp.get_context("spawn").Process):
    """
    The request pool to handle inference for a specific model.
    """

    FIX_SEED = 2021

    def __init__(
        self,
        pool_id: int,
        model_info: ModelInfo,
        device: torch.device,
        request_queue: mp.Queue,
        result_queue: mp.Queue,
    ):
        super().__init__()
        self.pool_id = pool_id
        self.model_info = model_info
        self.device = device

        self._waiting_queue = request_queue  # Requests that are waiting to be processed
        self._finished_queue = result_queue  # Requests that are finished
        self._batcher = BasicBatcher()
        self._stop_event = _WorkerStopFlag()
        config = AINodeDescriptor().get_config()
        self._request_scheduler = BoundedRequestBatcher(
            self._waiting_queue,
            self._stop_event,
            config.get_ain_inference_batch_max_requests(),
            config.get_ain_inference_batch_input_points(),
        )

        self._backend = None
        self._inference_pipeline = None
        self._logger = None

        # Fix inference seed
        random.seed(self.FIX_SEED)
        torch.manual_seed(self.FIX_SEED)
        np.random.seed(self.FIX_SEED)

    @staticmethod
    def _freeze_inference_attrs(value: Any):
        if isinstance(value, dict):
            return tuple(
                sorted(
                    (key, InferenceRequestPool._freeze_inference_attrs(item))
                    for key, item in value.items()
                )
            )
        if isinstance(value, (list, tuple)):
            return tuple(
                InferenceRequestPool._freeze_inference_attrs(item) for item in value
            )
        try:
            hash(value)
        except TypeError:
            return repr(value)
        return value

    def _build_batch_input_list(self, requests: list[InferenceRequest]):
        input_device = getattr(self._inference_pipeline, "input_device", self.device)
        batch_inputs = self._backend.move_tensor(
            self._batcher.batch_request(requests), input_device
        )
        return [{"targets": batch_inputs[i]} for i in range(batch_inputs.size(0))]

    def _step(self):
        all_requests: list[InferenceRequest] = self._request_scheduler.schedule_step()

        grouped_requests = defaultdict(list)
        for req in all_requests:
            if req.expired():
                req.mark_failed("AINode inference deadline exceeded before execution")
                self._finished_queue.put(InferenceResult.from_request(req))
                continue
            req.mark_running()
            if isinstance(self._inference_pipeline, ForecastPipeline):
                try:
                    ForecastPipeline._base_preprocess(
                        self._inference_pipeline,
                        req.model_inputs,
                        **req.inference_attrs,
                    )
                except Exception as error:
                    req.mark_failed(str(error))
                    self._finished_queue.put(InferenceResult.from_request(req))
                    continue
            if req.inference_attrs.get("predict_batches_jointly", False):
                key = (req.req_id,)
            else:
                key = (
                    req.target_count,
                    req.input_length,
                    req.output_length,
                    self._freeze_inference_attrs(req.inference_attrs),
                )
            grouped_requests[key].append(req)
        grouped_requests = list(grouped_requests.values())

        for requests in grouped_requests:
            live_requests = []
            for request in requests:
                if request.expired():
                    request.mark_failed(
                        "AINode inference deadline exceeded before execution"
                    )
                    self._finished_queue.put(InferenceResult.from_request(request))
                else:
                    live_requests.append(request)
            requests = live_requests
            if not requests:
                continue
            try:
                inference_attrs = requests[0].inference_attrs
                batch_input_list = self._build_batch_input_list(requests)
                batch_inputs = self._inference_pipeline.preprocess(
                    batch_input_list,
                    **inference_attrs,
                )
                if isinstance(self._inference_pipeline, ForecastPipeline):
                    batch_output = self._inference_pipeline.forecast(
                        batch_inputs,
                        **inference_attrs,
                    )
                elif isinstance(self._inference_pipeline, ClassificationPipeline):
                    batch_output = self._inference_pipeline.classify(
                        batch_inputs,
                        **inference_attrs,
                    )
                elif isinstance(self._inference_pipeline, ChatPipeline):
                    batch_output = self._inference_pipeline.chat(
                        batch_inputs,
                        **inference_attrs,
                    )
                else:
                    batch_output = None
                    self._logger.error("[Inference] Unsupported pipeline type.")
                batch_output_list = self._inference_pipeline.postprocess(
                    batch_output, **inference_attrs
                )
                # Results cross the process boundary on the CPU. Transfer the
                # whole batch once; per-request GPU buffers add needless copies.
                batch_output = (
                    torch.stack([output for output in batch_output_list], dim=0)
                    .detach()
                    .cpu()
                )
                offset = 0
                for request in requests:
                    cur_batch_size = request.batch_size
                    cur_output = batch_output[offset : offset + cur_batch_size]
                    offset += cur_batch_size
                    request.write_step_output(cur_output)

                    if request.is_finished():
                        self._finished_queue.put(InferenceResult.from_request(request))
                        self._logger.debug(
                            f"[Inference][{self.device}][Pool-{self.pool_id}][ID-{request.req_id}] Request is finished"
                        )
                    else:
                        self._request_scheduler.requeue(request)
                        self._logger.debug(
                            f"[Inference][{self.device}][Pool-{self.pool_id}][ID-{request.req_id}] Request is not finished, re-queueing"
                        )
            except Exception as e:
                error_traceback = traceback.format_exc()
                self._logger.error(
                    f"[Inference][{self.device}][Pool-{self.pool_id}] Failed to execute requests "
                    f"{[request.req_id for request in requests]}: {e}\n{error_traceback}"
                )
                for request in requests:
                    request.mark_failed(f"{e}\n{error_traceback}")
                    self._finished_queue.put(InferenceResult.from_request(request))
                continue

        return

    def _requests_execute_loop(self):
        while not self._stop_event.is_set():
            self._step()

    def run(self):
        self._waiting_queue._writer.close()
        self._finished_queue._reader.close()
        self._logger = Logger(
            INFERENCE_LOG_FILE_NAME_PREFIX_TEMPLATE.format(self.device)
        )
        self._backend = DeviceManager()
        try:
            self._inference_pipeline = load_pipeline(self.model_info, self.device)
        except Exception as error:
            self._finished_queue.put((self.pool_id, str(error)))
            while not self._stop_event.is_set():
                time.sleep(0.05)
            return
        self._finished_queue.put((self.pool_id, None))

        self._logger.info(
            f"[Inference][{self.device}][Pool-{self.pool_id}] Worker ready"
        )
        self._requests_execute_loop()

    def stop(self):
        self._stop_event.set()
