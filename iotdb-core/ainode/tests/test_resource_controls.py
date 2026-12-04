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
import unittest
from unittest.mock import MagicMock, patch

import torch

from iotdb.ainode.core.inference.inference_request_pool import PoolState
from iotdb.ainode.core.inference.pool_controller import PoolController
from iotdb.ainode.core.manager.utils import evaluate_system_resources


class ResourceControlsTest(unittest.TestCase):
    def test_memory_query_uses_requested_cuda_device(self):
        device = torch.device("cuda:1")
        with patch("torch.cuda.mem_get_info", return_value=(123, 456)) as memory:
            result = evaluate_system_resources(device)
        memory.assert_called_once_with(device)
        self.assertEqual(result["total_mem"], 456)

    def test_unload_wait_yields_cpu_until_busy_pool_drains(self):
        controller = PoolController.__new__(PoolController)
        controller._registry_lock = threading.RLock()
        controller.get_pool_ids = MagicMock(return_value=[0])
        controller.get_load = MagicMock(side_effect=[1, 1, 0])
        controller.get_state = MagicMock(return_value=PoolState.RUNNING)
        controller.set_state = MagicMock()
        controller.get_request_pool = MagicMock()
        controller._erase_pool = MagicMock()
        controller._stop_event = MagicMock()
        controller._stop_event.is_set.return_value = False
        controller._shrink_pools_on_device("chronos2", torch.device("cpu"), 1)
        controller._stop_event.wait.assert_called_once_with(0.01)
        controller._erase_pool.assert_called_once_with(
            "chronos2", torch.device("cpu"), 0
        )


if __name__ == "__main__":
    unittest.main()
