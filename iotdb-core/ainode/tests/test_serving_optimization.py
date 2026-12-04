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

import pickle
import queue
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import test_inference_inputs as input_tests
import torch

from iotdb.ainode.core.inference.batcher.bounded_request_batcher import (
    BoundedRequestBatcher,
)
from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceResult,
)


class ServingOptimizationTest(unittest.TestCase):
    def test_sdk_bulk_timestamps_match_scalar_conversion(self):
        from iotdb.utils.iotdb_rpc_dataset import _timestamp_column_to_series
        from iotdb.utils.rpc_utils import convert_to_timestamp

        for precision in ("ms", "us", "ns"):
            for timezone in ("UTC", "Asia/Shanghai", "America/New_York"):
                for endian in ("<i8", ">i8"):
                    with self.subTest(
                        precision=precision, timezone=timezone, endian=endian
                    ):
                        values = np.array([-1, 0, 1457848800000], dtype=endian)
                        actual = _timestamp_column_to_series(
                            values, precision, timezone
                        )
                        expected = pd.Series(
                            [
                                convert_to_timestamp(int(v), precision, timezone)
                                for v in values
                            ],
                            dtype=object,
                        )
                        pd.testing.assert_series_equal(actual, expected)

    def test_sdk_bulk_timestamps_handle_empty_and_wide_dates(self):
        from iotdb.utils.iotdb_rpc_dataset import _timestamp_column_to_series
        from iotdb.utils.rpc_utils import convert_to_timestamp

        self.assertEqual(
            len(_timestamp_column_to_series(np.array([], dtype="i8"), "ms", "UTC")), 0
        )
        values = np.array([32503680000000], dtype="i8")
        actual = _timestamp_column_to_series(values, "ms", "UTC")
        expected = pd.Series(
            [convert_to_timestamp(int(values[0]), "ms", "UTC")], dtype=object
        )
        pd.testing.assert_series_equal(actual, expected)

    def test_result_packet_has_no_request_inputs_or_torch_storage(self):
        req = InferenceRequest(
            "packet", "chronos2", inputs=torch.ones(1, 1, 4), output_length=2
        )
        req.write_step_output(torch.tensor([[[3.0, 4.0]]]))
        packet = InferenceResult.from_request(req)
        self.assertIsInstance(packet.output, np.ndarray)
        self.assertEqual(set(vars(packet)), {"req_id", "output", "error"})
        restored = pickle.loads(pickle.dumps(packet))
        torch.testing.assert_close(
            restored.get_final_output(), torch.tensor([[[3.0, 4.0]]])
        )
        req.output_tensor.zero_()
        torch.testing.assert_close(
            restored.get_final_output(), torch.tensor([[[3.0, 4.0]]])
        )

    def test_failed_result_has_no_output_payload(self):
        req = InferenceRequest(
            "bad", "chronos2", inputs=torch.ones(1, 1, 4), output_length=2
        )
        req.mark_failed("input error")
        packet = InferenceResult.from_request(req)
        self.assertEqual(packet.error, "input error")
        self.assertIsNone(packet.output)

    def request(self, name, value=1.0):
        return InferenceRequest(
            name,
            "chronos2",
            inputs=torch.full((1, 2, 4), value),
            output_length=2,
        )

    def test_independent_multitarget_requests_share_one_forward(self):
        reqs = [self.request("a", 1.0), self.request("b", 10.0)]
        pool = input_tests.InferenceInputsTest().pool(reqs)
        pool._step()
        self.assertEqual(len(pool._inference_pipeline.calls), 1)
        results = [pool._finished_queue.get_nowait() for _ in reqs]
        torch.testing.assert_close(
            results[0].get_final_output(), torch.full((1, 2, 2), 1.0)
        )
        torch.testing.assert_close(
            results[1].get_final_output(), torch.full((1, 2, 2), 10.0)
        )

    def test_plain_joint_requests_keep_their_own_input_groups(self):
        reqs = [
            InferenceRequest(
                name,
                "chronos2",
                inputs=torch.ones(1, 4),
                output_length=2,
                inference_attrs={"predict_batches_jointly": True},
            )
            for name in ("a", "b")
        ]
        pool = input_tests.InferenceInputsTest().pool(reqs)
        pool._step()
        self.assertEqual(len(pool._inference_pipeline.calls), 2)

    def test_rpc_boolean_options_reach_inference_as_booleans(self):
        from iotdb.ainode.core.manager.inference_manager import InferenceManager
        from iotdb.thrift.ainode.ttypes import TForecastReq

        manager = InferenceManager.__new__(InferenceManager)
        manager._admit = MagicMock(return_value=None)
        manager._inflight_slots = MagicMock()
        manager._model_manager = MagicMock()
        manager._model_manager.is_model_registered.return_value = False
        manager._execute_prepared = MagicMock(return_value=torch.zeros(1, 1, 2))
        module = "iotdb.ainode.core.manager.inference_manager"
        with patch(
            module + ".convert_tsblock_to_tensor", return_value=torch.ones(1, 1, 4)
        ):
            for value, expected in (("false", False), ("TRUE", True)):
                with self.subTest(value=value):
                    response = manager.forecast(
                        TForecastReq(
                            modelId="chronos2",
                            inputData=b"",
                            outputLength=2,
                            options={"predict_batches_jointly": value},
                        )
                    )
                    self.assertEqual(response.status.code, 200)
                    request = manager._execute_prepared.call_args.args[3]()
                    self.assertIs(
                        request.inference_attrs["predict_batches_jointly"], expected
                    )
            manager._execute_prepared.reset_mock()
            response = manager.forecast(
                TForecastReq(
                    modelId="chronos2",
                    inputData=b"",
                    outputLength=2,
                    options={"predict_batches_jointly": "invalid"},
                )
            )
            self.assertNotEqual(response.status.code, 200)
            manager._execute_prepared.assert_not_called()

    def batcher(self, sizes, budget=5, limit=32):
        q = queue.Queue()
        for index, size in enumerate(sizes):
            q.put(
                SimpleNamespace(
                    req_id=index, model_inputs=[{"targets": torch.ones(1, size)}]
                )
            )
        return BoundedRequestBatcher(q, threading.Event(), limit, budget)

    def test_continuations_alternate_with_new_requests(self):
        batcher = self.batcher([1, 1, 1], limit=1)
        continuation = SimpleNamespace(req_id="continuation", model_inputs=[])
        batcher.requeue(continuation)
        self.assertEqual(batcher.schedule_step()[0].req_id, 0)
        self.assertIs(batcher.schedule_step()[0], continuation)
        self.assertEqual(batcher.schedule_step()[0].req_id, 1)

    def test_over_budget_first_request_is_admitted_without_memory_gate(self):
        batcher = self.batcher([20, 2])
        with patch(
            "torch.cuda.memory_allocated",
            side_effect=AssertionError("must not gate on resident weights"),
        ):
            self.assertEqual([r.req_id for r in batcher.schedule_step()], [0])
            self.assertEqual([r.req_id for r in batcher.schedule_step()], [1])

    def test_budget_overflow_preserves_fifo(self):
        batcher = self.batcher([3, 3, 2])
        self.assertEqual([r.req_id for r in batcher.schedule_step()], [0])
        self.assertEqual([r.req_id for r in batcher.schedule_step()], [1, 2])

    def test_batch_request_limit_is_enforced(self):
        batcher = self.batcher([1, 1, 1], budget=20, limit=2)
        self.assertEqual([r.req_id for r in batcher.schedule_step()], [0, 1])
        self.assertEqual([r.req_id for r in batcher.schedule_step()], [2])

    def test_batch_budget_counts_all_targets(self):
        self.assertEqual(
            BoundedRequestBatcher._points(self.request("r").model_inputs), 8
        )

    def test_batcher_stops_without_waiting(self):
        batcher = self.batcher([])
        batcher.stop_event.set()
        self.assertEqual(batcher.schedule_step(), [])

    def test_nonpositive_batch_budget_is_rejected(self):
        with self.assertRaises(ValueError):
            self.batcher([], budget=0)


if __name__ == "__main__":
    unittest.main()
