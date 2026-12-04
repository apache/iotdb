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
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from typing import Dict, Optional

import torch
import torch.multiprocessing as mp

from iotdb.ainode.core.exception import InferenceModelInternalException
from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceRequestProxy,
)
from iotdb.ainode.core.inference.inference_request_pool import (
    InferenceRequestPool,
    PoolState,
)
from iotdb.ainode.core.inference.pool_group import PoolGroup
from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.manager.model_manager import ModelManager
from iotdb.ainode.core.util.atmoic_int import AtomicInt
from iotdb.ainode.core.util.decorator import synchronized
from iotdb.ainode.core.util.thread_name import ThreadName

logger = Logger()
_SPAWN = mp.get_context("spawn")


def _close_request_queue(request_queue, deadline):
    """Wake a full parent feeder after its only reader has exited."""
    request_queue.cancel_join_thread()
    request_queue._reader.close()
    request_queue.close()
    feeder = request_queue._thread
    if feeder is not None:
        feeder.join(max(0, deadline - time.monotonic()))
        if feeder.is_alive():
            raise RuntimeError("Inference request feeder did not exit")
    request_queue._writer.close()


def configure_request_pipe(request_queue):
    """Optionally hold a small-request batch in the pipe, before the worker starts."""
    requested = int(os.environ.get("AINODE_REQUEST_PIPE_BYTES", "0"))
    if not requested:
        return None
    if not 4096 <= requested <= 1048576:
        raise ValueError("Request pipe size must be 4096..1048576 bytes")
    try:
        import fcntl

        return fcntl.fcntl(
            request_queue._writer.fileno(), fcntl.F_SETPIPE_SZ, requested
        )
    except (ImportError, AttributeError, OSError) as error:
        logger.warning(
            f"Request pipe sizing unavailable; keeping platform default: {error}"
        )
        return None


class PoolController:
    """
    A controller for handling inference request pools.
    """

    def __init__(self, result_queue: mp.Queue):
        self._model_manager = ModelManager()
        # structure: {model_id: {device_id: PoolGroup}}
        self._request_pool_map: Dict[str, Dict[torch.device, PoolGroup]] = {}
        self._registry_lock = threading.RLock()
        self._managed_models = set()
        self._desired = {}
        self._ready = {}
        self._fault = None
        self._unconfirmed_start = False
        self._transition_counts = {}
        self._new_pool_id = AtomicInt()
        self._result_queue = result_queue
        self._stop_event = threading.Event()

        # for pool instances control
        self._task_queue = queue.Queue(maxsize=64)
        self._pool_control_worker_thread = threading.Thread(
            target=self._worker_loop, daemon=True
        )
        self._executor = ThreadPoolExecutor(
            max_workers=8, thread_name_prefix=ThreadName.INFERENCE_POOL_CONTROLLER.value
        )
        self._pool_control_worker_thread.start()

    # =============== Automatic Pool Management (Developing) ===============
    @synchronized(threading.Lock())
    def first_req_init(self, model_id: str, device):
        """
        Initialize the pools when the first request for the given model_id arrives.
        """
        pass
        # if not self.has_request_pools(model_id, device.index):
        #     # TODO: choose a device based on some strategy
        #     device = self.DEFAULT_DEVICE
        #     actions = self._pool_scheduler.schedule(model_id, device)
        #     for action in actions:
        #         if action.action == ScaleActionType.SCALE_UP:
        #             # initialize the first pool
        #             self._first_pool_init(action.model_id, str(device))
        #             # start a background thread to expand pools
        #             expand_thread = threading.Thread(
        #                 target=self._expand_pools_on_device,
        #                 args=(action.model_id, str(device), action.amount - 1),
        #                 daemon=True,
        #             )
        #             expand_thread.start()
        #         elif action.action == ScaleActionType.SCALE_DOWN:
        #             # TODO: implement scale down logic
        #             pass

    def _first_pool_init(self, model_id: str, device_str: str):
        """
        Initialize the first pool for the given model_id.
        Ensure the pool is ready before returning.
        """
        pass
        # device = torch.device(device_str)
        # device_id = device.index
        #
        # first_queue = mp.Queue()
        # ready_event = mp.Event()
        # first_pool = InferenceRequestPool(
        #     pool_id=0,
        #     model_id=model_id,
        #     device=device_str,
        #     request_queue=first_queue,
        #     result_queue=self._result_queue,
        #     ready_event=ready_event,
        # )
        # first_pool.start()
        # self._register_pool(model_id, device_str, 0, first_pool, first_queue)
        #
        # if not ready_event.wait(timeout=30):
        #     self._erase_pool(model_id, device_id, 0)
        #     logger.error(
        #         f"[Inference][{device}][Pool-0] Pool failed to be ready in time"
        #     )
        # else:
        #     self.set_state(model_id, device_id, 0, PoolState.RUNNING)
        #     logger.info(
        #         f"[Inference][{device}][Pool-0] Pool started running for model {model_id}"
        #     )

    # =============== Pool Management ===============
    def load_model(self, model_id: str, device_id_list: list[torch.device]):
        """
        Load the model to the specified devices asynchronously.
        Args:
            model_id (str): The ID of the model to be loaded.
            device_id_list (list[torch.device]): List of device_ids where the model should be loaded.
        """
        self._enqueue_model_task(self._load_one_model_task, model_id, device_id_list)

    def unload_model(self, model_id: str, device_id_list: list[torch.device]):
        """
        Unload the model from the specified devices asynchronously.
        Args:
            model_id (str): The ID of the model to be unloaded.
            device_id_list (list[torch.device]): List of device_ids where the model should be unloaded.
        """
        self._enqueue_model_task(self._unload_one_model_task, model_id, device_id_list)

    def _enqueue_model_task(self, task, model_id, device_ids):
        with self._registry_lock:
            if self._stop_event.is_set():
                raise InferenceModelInternalException("Model pool is stopping")
            device_ids = list(dict.fromkeys(device_ids))
            loading = task == self._load_one_model_task
            if loading:
                occupied = {
                    device for owner, device in self._desired if owner != model_id
                }
                device_ids = [device for device in device_ids if device not in occupied]
            else:
                device_ids = [
                    device
                    for device in device_ids
                    if (model_id, device) in self._desired
                    or self.has_request_pools(model_id, device)
                ]
            if not device_ids:
                return
            load_token = object() if loading else None
            kwargs = {"load_token": load_token} if loading else {}
            try:
                self._task_queue.put_nowait((task, (model_id, device_ids), kwargs))
            except queue.Full:
                raise InferenceModelInternalException("Model lifecycle queue is full")
            self._managed_models.add(model_id)
            self._transition_counts[model_id] = (
                self._transition_counts.get(model_id, 0) + 1
            )
            targets = {(model_id, device) for device in device_ids}
            if loading:
                self._desired.update(dict.fromkeys(targets, load_token))
            else:
                for target in targets:
                    self._desired.pop(target, None)

    def desired_residency(self):
        with self._registry_lock:
            return set(self._desired), set(self._managed_models)

    def restore_residency(self, desired, managed, deadline):
        self._desired.update(dict.fromkeys(desired))
        self._managed_models.update(managed)
        for model_id, device in sorted(
            desired, key=lambda target: (str(target[1]), target[0])
        ):
            self._expand_pools_on_device(model_id, device, 1, deadline)
        fault = self.worker_fault()
        if fault is not None:
            raise RuntimeError(fault)

    def requires_loaded_pool(self, model_id):
        with self._registry_lock:
            return model_id in self._managed_models

    def pool_snapshot(self):
        with self._registry_lock:
            groups = [
                group
                for devices in self._request_pool_map.values()
                for group in devices.values()
            ]
        result = {}
        for group in groups:
            with group._lock:
                for pool_id, (process, _) in group.pool_group.items():
                    result[pool_id] = (process, group.pool_states.get(pool_id), group)
        return result

    def worker_fault(self):
        with self._registry_lock:
            if self._fault is not None:
                return self._fault
            for pool_id, (process, state, group) in self.pool_snapshot().items():
                if state == PoolState.FAILED or (
                    state in (PoolState.RUNNING, PoolState.DRAINING, PoolState.STOPPING)
                    and not process.is_alive()
                    and not (
                        state == PoolState.STOPPING
                        and process.exitcode == 0
                        and group.get_load(pool_id) == 0
                    )
                ):
                    return f"Inference worker {pool_id} exited unexpectedly"
        return None

    def mark_ready(self, pool_id, error):
        with self._registry_lock:
            if pool_id in self._ready:
                self._ready[pool_id].append(error)

    def show_loaded_models(
        self, device_id_list: list[torch.device]
    ) -> Dict[str, Dict[str, int]]:
        with self._registry_lock:
            """
            Show loaded model instances on the specified devices.
            Args:
                device_id_list (list[torch.device]): List of device_ids where to examine loaded instances.
            Return:
                Dict[str, Dict[str, int]]: Dict[device_id, Dict[model_id, Count(instances)]].
            """
            result = {}
            for device_id in device_id_list:
                device_models = {}
                for model_id, device_map in self._request_pool_map.items():
                    if device_id in device_map:
                        pool_group = device_map[device_id]
                        device_models[model_id] = pool_group.get_running_pool_count()
                device_key = (
                    device_id.type if device_id.index is None else str(device_id.index)
                )
                result[device_key] = device_models
            return result

    def _worker_loop(self):
        while not self._stop_event.is_set():
            try:
                task = self._task_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            task_fn, args, kwargs = task
            try:
                if not self._stop_event.is_set():
                    task_fn(*args, **kwargs)
            except Exception as e:
                logger.error(f"Error executing task: {e}")
            finally:
                with self._registry_lock:
                    model_id = args[0]
                    self._transition_counts[model_id] -= 1
                self._task_queue.task_done()

    def _load_one_model_task(
        self, model_id: str, device_id_list: list[torch.device], load_token: object
    ):
        def _load_one_model_on_device_task(device_id: torch.device):
            if not self.has_pool_on_device(device_id):
                try:
                    self._expand_pools_on_device(model_id, device_id, 1)
                except Exception:
                    with self._registry_lock:
                        target = (model_id, device_id)
                        if (
                            self._desired.get(target) is load_token
                            and not self._stop_event.is_set()
                            and not self.has_pool_on_device(device_id)
                        ):
                            del self._desired[target]
                    raise
            else:
                logger.info(
                    f"[Inference][{device_id}] There are already pools on this device."
                )

        load_model_futures = [
            self._executor.submit(_load_one_model_on_device_task, device)
            for device in device_id_list
        ]
        wait(load_model_futures)
        for future in load_model_futures:
            future.result()

    def _unload_one_model_task(self, model_id: str, device_id_list: list[torch.device]):
        def _unload_one_model_on_device_task(device_id: torch.device):
            if self.has_request_pools(model_id, device_id):
                self._shrink_pools_on_device(model_id, device_id, 1)
            else:
                logger.info(
                    f"[Inference][{device_id}] Model {model_id} is not installed."
                )

        unload_model_futures = [
            self._executor.submit(_unload_one_model_on_device_task, device)
            for device in device_id_list
        ]
        wait(unload_model_futures)
        for future in unload_model_futures:
            future.result()

    # def _load_model_task(self, model_id: str, device_id_list: list[torch.device]):
    #     def _load_model_on_device_task(device_id: torch.device):
    #         if not self.has_request_pools(model_id, device_id):
    #             actions = self._pool_scheduler.schedule_load_model_to_device(
    #                 self._model_manager.get_model_info(model_id), device_id
    #             )
    #             for action in actions:
    #                 if action.action == ScaleActionType.SCALE_UP:
    #                     self._expand_pools_on_device(
    #                         action.model_id, device_id, action.amount
    #                     )
    #                 elif action.action == ScaleActionType.SCALE_DOWN:
    #                     self._shrink_pools_on_device(
    #                         action.model_id, device_id, action.amount
    #                     )
    #         else:
    #             logger.info(
    #                 f"[Inference][{device_id}] Model {model_id} is already installed."
    #             )
    #
    #     load_model_futures = self._executor.submit_batch(
    #         device_id_list, _load_model_on_device_task
    #     )
    #     concurrent.futures.wait(
    #         load_model_futures, return_when=concurrent.futures.ALL_COMPLETED
    #     )
    #
    # def _unload_model_task(self, model_id: str, device_id_list: list[torch.device]):
    #     def _unload_model_on_device_task(device_id: torch.device):
    #         if self.has_request_pools(model_id, device_id):
    #             actions = self._pool_scheduler.schedule_unload_model_from_device(
    #                 self._model_manager.get_model_info(model_id), device_id
    #             )
    #             for action in actions:
    #                 if action.action == ScaleActionType.SCALE_DOWN:
    #                     self._shrink_pools_on_device(
    #                         action.model_id, device_id, action.amount
    #                     )
    #                 elif action.action == ScaleActionType.SCALE_UP:
    #                     self._expand_pools_on_device(
    #                         action.model_id, device_id, action.amount
    #                     )
    #         else:
    #             logger.info(
    #                 f"[Inference][{device_id}] Model {model_id} is not installed."
    #             )
    #
    #     unload_model_futures = self._executor.submit_batch(
    #         device_id_list, _unload_model_on_device_task
    #     )
    #     concurrent.futures.wait(
    #         unload_model_futures, return_when=concurrent.futures.ALL_COMPLETED
    #     )

    def _expand_pools_on_device(
        self, model_id: str, device_id: torch.device, count: int, deadline=None
    ):
        """
        Expand the pools for the given model_id and device_id sequentially.
        Args:
            model_id (str): The ID of the model.
            device_id (torch.device): The ID of the device.
            count (int): The number of pools to be expanded.
        """

        def _expand_pool_on_device(*_):
            from iotdb.ainode.core.manager.utils import (
                INFERENCE_EXTRA_MEMORY_RATIO,
                MODEL_MEM_USAGE_MAP,
                evaluate_system_resources,
            )

            ready_deadline = time.monotonic() + 300 if deadline is None else deadline
            if self._stop_event.is_set() or time.monotonic() >= ready_deadline:
                raise RuntimeError("Model worker startup cancelled")
            memory_estimate = MODEL_MEM_USAGE_MAP.get(model_id)
            if memory_estimate is not None:
                required = memory_estimate * INFERENCE_EXTRA_MEMORY_RATIO
                if evaluate_system_resources(device_id)["free_mem"] < required:
                    raise RuntimeError(
                        f"Insufficient free memory to load {model_id} on {device_id}"
                    )
            pool_id = self._new_pool_id.get_and_increment()
            model_info = self._model_manager.get_model_info(model_id)
            request_queue = _SPAWN.Queue()
            try:
                request_queue._ignore_epipe = True
                actual_pipe_size = configure_request_pipe(request_queue)
                if actual_pipe_size is not None:
                    logger.info(
                        f"Inference request pipe capacity: {actual_pipe_size} bytes"
                    )
                pool = InferenceRequestPool(
                    pool_id=pool_id,
                    model_info=model_info,
                    device=device_id,
                    request_queue=request_queue,
                    result_queue=self._result_queue,
                )
                with self._registry_lock:
                    if self._stop_event.is_set() or self._fault is not None:
                        raise RuntimeError("Model worker startup cancelled")
                    self._register_pool(
                        model_id, device_id, pool_id, pool, request_queue
                    )
                    ready = self._ready[pool_id] = []
                    try:
                        pool.start()
                    except Exception:
                        if pool.pid is None:
                            self._unconfirmed_start = True
                        self._fault = (
                            f"Model worker start failed for {model_id} on {device_id}"
                        )
                        raise
            except Exception:
                if pool_id not in self._ready:
                    _close_request_queue(request_queue, ready_deadline)
                raise

            while not self._stop_event.is_set():
                with self._registry_lock:
                    if ready:
                        load_error = ready[0]
                        if load_error is not None:
                            break
                        if pool.is_alive():
                            self.set_state(
                                model_id, device_id, pool_id, PoolState.RUNNING
                            )
                            return
                    if not pool.is_alive() or time.monotonic() >= ready_deadline:
                        self._fault = f"Model worker failed to become ready: {model_id} on {device_id}"
                        raise RuntimeError(self._fault)
                self._stop_event.wait(0.05)
            if self._stop_event.is_set():
                raise RuntimeError("Model worker startup cancelled")
            self._erase_pool(model_id, device_id, pool_id, load_failed=True)
            raise RuntimeError(
                f"Failed to load {model_id} on {device_id}: {load_error}"
            )

        # Loading sequentially prevents simultaneous model copies from all
        # observing the same free memory and overcommitting the device.
        for _ in range(count):
            _expand_pool_on_device()

    def _shrink_pools_on_device(
        self, model_id: str, device_id: torch.device, count: int
    ):
        """
        Shrink the pools for the given model_id by count sequentially.
        TODO: shrink pools in parallel
        """

        with self._registry_lock:
            pool_ids = self.get_pool_ids(model_id, device_id)
            final_stop_pools = sorted(
                pool_ids,
                key=lambda pool_id: self.get_load(model_id, device_id, pool_id),
            )[:count]
            for pool_id in final_stop_pools:
                if self.get_state(model_id, device_id, pool_id) == PoolState.RUNNING:
                    self.set_state(model_id, device_id, pool_id, PoolState.DRAINING)
        while final_stop_pools and not self._stop_event.is_set():
            for pool_id in final_stop_pools[:]:
                if self.get_load(model_id, device_id, pool_id) == 0:
                    self._erase_pool(model_id, device_id, pool_id)
                    final_stop_pools.remove(pool_id)
            if final_stop_pools:
                self._stop_event.wait(0.01)

    def _register_pool(
        self,
        model_id: str,
        device_id: torch.device,
        pool_id: int,
        request_pool: InferenceRequestPool,
        request_queue: mp.Queue,
    ):
        """
        Register a new inference request pool for the given model_id, device and pool_id.
        """
        self.set_request_pool_map(
            model_id, device_id, pool_id, request_pool, request_queue
        )
        pool_group: PoolGroup = self.get_request_pools_group(model_id, device_id)
        pool_group.set_state(pool_id, PoolState.INITIALIZING)
        logger.info(
            f"[Inference][{device_id}][Pool-{pool_id}] Pool initializing for model {model_id}"
        )

    def _erase_pool(self, model_id, device_id, pool_id, load_failed=False):
        with self._registry_lock:
            group = self.get_request_pools_group(model_id, device_id)
            process = group.get_request_pool(pool_id)
            request_queue = group.get_request_queue(pool_id)
            if self._stop_event.is_set():
                raise RuntimeError("Model worker shutdown cancelled")
            if not process.is_alive() and not (load_failed and process.exitcode == 0):
                self._fault = f"Inference worker {pool_id} exited before shutdown"
                raise RuntimeError(self._fault)
            process.stop()
            group.set_state(pool_id, PoolState.STOPPING)
        try:
            process.join(timeout=2)
            if process.exitcode != 0:
                raise RuntimeError(f"Inference worker {pool_id} did not exit cleanly")
            _close_request_queue(request_queue, time.monotonic() + 2)
        except Exception as error:
            with self._registry_lock:
                self._fault = str(error)
            raise
        with self._registry_lock:
            group.remove_pool(pool_id)
            self._ready.pop(pool_id, None)
            process.close()
            if not group.get_pool_ids():
                self._request_pool_map[model_id].pop(device_id, None)
            if not self._request_pool_map[model_id]:
                self._request_pool_map.pop(model_id, None)

        # =============== Request Management ===============

    def add_request(self, req: InferenceRequest, infer_proxy: InferenceRequestProxy):
        model_id = req.model_id
        with self._registry_lock:
            if self._transition_counts.get(model_id, 0):
                raise InferenceModelInternalException(
                    "Model is loading or unloading; retry after it is ready"
                )
            groups = [
                group
                for group in self._request_pool_map.get(model_id, {}).values()
                if group.get_running_pool_count()
            ]
            if not groups:
                raise InferenceModelInternalException(
                    "No healthy inference worker; LOAD MODEL before retrying"
                )
            random.choice(groups).dispatch_request(req, infer_proxy)

    # =============== Getters / Setters ===============
    def get_state(
        self, model_id: str, device_id: torch.device, pool_id: int
    ) -> Optional[PoolState]:
        """
        Get the state of the specified pool based on model_id, device_id, and pool_id.
        """
        pool_group = self.get_request_pools_group(model_id, device_id)
        if pool_group:
            return pool_group.get_state(pool_id)
        return None

    def set_state(
        self, model_id: str, device_id: torch.device, pool_id: int, state: PoolState
    ):
        """
        Set the state of the specified pool based on model_id, device_id, and pool_id.
        """
        pool_group = self.get_request_pools_group(model_id, device_id)
        if pool_group:
            pool_group.set_state(pool_id, state)

    def get_device_ids(self, model_id) -> list[torch.device]:
        with self._registry_lock:
            """
            Get the list of device IDs for the given model_id, where the corresponding instances are loaded.
            """
            if model_id in self._request_pool_map:
                return list(self._request_pool_map[model_id].keys())
            return []

    def get_pool_ids(self, model_id: str, device_id: torch.device) -> list[int]:
        """
        Get the list of pool IDs for the given model_id and device_id.
        """
        pool_group = self.get_request_pools_group(model_id, device_id)
        if pool_group:
            return pool_group.get_pool_ids()
        return []

    def has_request_pools(self, model_id: str, device_id: torch.device = None) -> bool:
        with self._registry_lock:
            """
            Check if there are request pools for the given model_id ((optional) and device_id).
            """
            if model_id not in self._request_pool_map:
                return False
            if device_id is not None:
                return device_id in self._request_pool_map[model_id]
            return True

    def has_running_pools(self, model_id: str) -> bool:
        with self._registry_lock:
            """
            Check if there are running pools for the given model_id.
            """
            if model_id not in self._request_pool_map:
                return False
            for device_id, pool_group in self._request_pool_map[model_id].items():
                if pool_group.get_running_pool_count():
                    return True
            return False

    def has_pool_on_device(self, device_id: torch.device) -> bool:
        """
        Check if there are pools on the given device_id.
        """
        with self._registry_lock:
            return any(device_id in pools for pools in self._request_pool_map.values())

    def get_request_pools_group(
        self, model_id: str, device_id: torch.device
    ) -> Optional[PoolGroup]:
        with self._registry_lock:
            if (
                model_id in self._request_pool_map
                and device_id in self._request_pool_map[model_id]
            ):
                return self._request_pool_map[model_id][device_id]
            else:
                return None

    def get_request_pool(
        self, model_id: str, device_id: torch.device, pool_id: int
    ) -> Optional[InferenceRequestPool]:
        pool_group = self.get_request_pools_group(model_id, device_id)
        if pool_group:
            return pool_group.get_request_pool(pool_id)
        return None

    def get_request_queue(
        self, model_id: str, device_id: torch.device, pool_id: int
    ) -> Optional[mp.Queue]:
        pool_group = self.get_request_pools_group(model_id, device_id)
        if pool_group:
            return pool_group.get_request_queue(pool_id)
        return None

    def set_request_pool_map(
        self,
        model_id: str,
        device_id: torch.device,
        pool_id: int,
        request_pool: InferenceRequestPool,
        request_queue: mp.Queue,
    ):
        with self._registry_lock:
            """
            Set the request pool map for the given model_id, device and pool_id.
            """
            if model_id not in self._request_pool_map:
                self._request_pool_map[model_id] = {}
            if device_id not in self._request_pool_map[model_id]:
                self._request_pool_map[model_id][device_id] = PoolGroup(model_id)
            self._request_pool_map[model_id][device_id].add_pool(
                pool_id, request_pool, request_queue
            )
            logger.info(
                f"[Inference][{device_id}][Pool-{pool_id}] Registered pool for model {model_id}"
            )

    def get_load(self, model_id: str, device_id: torch.device, pool_id: int) -> int:
        """
        Get the current load of the specified pool.
        """
        pool_group = self.get_request_pools_group(model_id, device_id)
        if pool_group:
            return pool_group.get_load(pool_id)
        return -1

    def begin_stop(self):
        with self._registry_lock:
            self._stop_event.set()

    @property
    def stopping(self):
        return self._stop_event.is_set()

    def stop(self, deadline):
        self.begin_stop()
        self._pool_control_worker_thread.join(max(0, deadline - time.monotonic()))
        if self._pool_control_worker_thread.is_alive():
            raise RuntimeError("Model lifecycle thread did not exit")
        self._executor.shutdown(wait=False, cancel_futures=True)
        with self._registry_lock:
            entries = [
                (pool_id, process, group.get_request_queue(pool_id), group)
                for pool_id, (process, _, group) in self.pool_snapshot().items()
            ]
        processes = [process for _, process, _, _ in entries if process.pid is not None]
        for process in processes:
            if process.is_alive():
                process.terminate()
        terminate_until = min(deadline, time.monotonic() + 2)
        for process in processes:
            process.join(max(0, terminate_until - time.monotonic()))
        for process in processes:
            if process.is_alive():
                process.kill()
        for process in processes:
            process.join(max(0, deadline - time.monotonic()))
        if self._unconfirmed_start or any(
            process.exitcode is None for process in processes
        ):
            raise RuntimeError("Could not confirm all model workers exited")
        for pool_id, process, request_queue, group in entries:
            _close_request_queue(request_queue, deadline)
            with self._registry_lock:
                group.remove_pool(pool_id)
                process.close()
                self._ready.pop(pool_id, None)
        with self._registry_lock:
            self._request_pool_map.clear()
