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

import queue
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import torch

from iotdb.ainode.core.config import AINodeDescriptor
from iotdb.ainode.core.constant import TSStatusCode
from iotdb.ainode.core.inference.batcher.basic_batcher import BasicBatcher
from iotdb.ainode.core.inference.inference_request import (
    InferenceRequest,
    InferenceRequestProxy,
)
from iotdb.ainode.core.inference.inference_request_pool import InferenceRequestPool
from iotdb.ainode.core.inference.pipeline.basic_pipeline import (
    ChatPipeline,
    ClassificationPipeline,
    ForecastPipeline,
)
from iotdb.ainode.core.manager.inference_manager import InferenceManager
from iotdb.ainode.core.model.chronos2.dataset import Chronos2Dataset
from iotdb.ainode.core.model.chronos2.pipeline_chronos2 import Chronos2Pipeline
from iotdb.ainode.core.model.sundial.pipeline_sundial import SundialPipeline
from iotdb.ainode.core.model.timer_xl.pipeline_timer import TimerPipeline
from iotdb.ainode.core.model.toto.pipeline_toto import TotoPipeline
from iotdb.ainode.core.util.serde import convert_tensor_to_tsblock
from iotdb.thrift.ainode.ttypes import TForecastReq, TInferenceReq


class RecordingPipeline(ForecastPipeline):
    def __init__(self):
        self.calls = []

    def forecast(self, inputs, **kwargs):
        self.calls.append((inputs, kwargs))
        return [
            item["targets"][:, -1:].expand(-1, kwargs["output_length"])
            for item in inputs
        ]


class RecordingOptions:
    def __init__(self):
        self.calls = []

    def preprocess(self, inputs, **options):
        self.calls.append(("preprocess", options))
        return inputs

    def run(self, inputs, **options):
        self.calls.append(("run", options))
        return [
            item["targets"][:, -1:].expand(-1, options["output_length"])
            for item in inputs
        ]

    def postprocess(self, outputs, **options):
        self.calls.append(("postprocess", options))
        return [output + float(options["offset"]) for output in outputs]


class RecordingForecastOptions(RecordingOptions, ForecastPipeline):
    forecast = RecordingOptions.run


class RecordingClassificationOptions(RecordingOptions, ClassificationPipeline):
    classify = RecordingOptions.run


class RecordingChatOptions(RecordingOptions, ChatPipeline):
    chat = RecordingOptions.run


class InferenceInputsTest(unittest.TestCase):
    def pool(self, requests):
        pool = InferenceRequestPool.__new__(InferenceRequestPool)
        pool.device = torch.device("cpu")
        pool.pool_id = 0
        pool._backend = SimpleNamespace(
            move_tensor=lambda tensor, device: tensor.to(device)
        )
        pool._batcher = BasicBatcher()
        pool._request_scheduler = SimpleNamespace(schedule_step=lambda: requests)
        pool._finished_queue = queue.Queue()
        pool._waiting_queue = queue.Queue()
        pool._logger = MagicMock()
        pool._inference_pipeline = RecordingPipeline()
        return pool

    def run_pipeline(self, pipeline, loaded, req):
        manager = InferenceManager.__new__(InferenceManager)
        manager._accepting = True
        manager._inflight_slots = threading.BoundedSemaphore(1)
        manager._cpu_slot = threading.BoundedSemaphore(1)
        manager._result_wrapper_lock = threading.RLock()
        manager._backend = SimpleNamespace(torch_device=torch.device)
        manager._model_manager = MagicMock()
        manager._model_manager.get_model_info.return_value.max_output_length = None
        controller = MagicMock()
        manager._runtime = SimpleNamespace(controller=controller, pending={})
        controller.has_running_pools.return_value = loaded
        controller.requires_loaded_pool.return_value = False

        def dispatch(request, proxy):
            pool = self.pool([request])
            pool._inference_pipeline = pipeline
            pool._step()
            result = pool._finished_queue.get_nowait()
            manager._finish_request(
                manager._runtime,
                result.req_id,
                output=result.get_final_output() if result.error is None else None,
                error=result.error,
            )

        controller.add_request.side_effect = dispatch
        with patch(
            "iotdb.ainode.core.manager.inference_manager.load_pipeline",
            return_value=pipeline,
        ):
            if isinstance(req, TForecastReq):
                return manager.forecast(req)
            return manager.inference(req)

    def test_invalid_output_length_is_rejected_before_inference(self):
        dataset = convert_tensor_to_tsblock(torch.ones(1, 4))
        max_output_length = 4
        with (
            patch.object(
                AINodeDescriptor().get_config(),
                "get_ain_inference_max_output_length",
                return_value=max_output_length,
            ),
            patch.object(InferenceManager, "_execute_prepared") as execute_prepared,
        ):
            for output_length in (0, -1, max_output_length + 1):
                with self.subTest(output_length=output_length):
                    req = TForecastReq(
                        modelId="custom",
                        inputData=dataset,
                        outputLength=output_length,
                    )
                    response = self.run_pipeline(MagicMock(), True, req)
                    self.assertEqual(
                        response.status.code,
                        TSStatusCode.AINODE_INTERNAL_ERROR.get_status_code(),
                    )
                    self.assertEqual(
                        response.status.message,
                        f"Attribute output_length expect value between 1 and "
                        f"{max_output_length}, got {output_length} instead.",
                    )
            execute_prepared.assert_not_called()

    def test_cpu_and_pool_forward_options_to_all_pipeline_stages(self):
        dataset = convert_tensor_to_tsblock(torch.ones(1, 4))
        for pipeline_type in (
            RecordingForecastOptions,
            RecordingClassificationOptions,
            RecordingChatOptions,
        ):
            for offset in ("2", "5"):
                expected_options = {
                    "output_length": 2,
                    "predict_batches_jointly": False,
                    "revin": "false",
                    "batch_size": "3",
                    "num_samples": "4",
                    "offset": offset,
                }
                req = TInferenceReq(
                    modelId="custom",
                    dataset=dataset,
                    inferenceAttributes={
                        "outputLength": "2",
                        "_ain_timeout_ms": "10000",
                        "predict_batches_jointly": "false",
                        "revin": "false",
                        "batch_size": "3",
                        "num_samples": "4",
                        "offset": offset,
                    },
                )
                expected = convert_tensor_to_tsblock(
                    torch.full((1, 2), 1 + float(offset), dtype=torch.float64)
                )
                for loaded in (False, True):
                    with self.subTest(
                        pipeline=pipeline_type.__name__, offset=offset, loaded=loaded
                    ):
                        pipeline = pipeline_type()
                        response = self.run_pipeline(pipeline, loaded, req)
                        self.assertEqual(
                            response.status.code, 200, response.status.message
                        )
                        self.assertEqual(response.inferenceResult, [expected])
                        self.assertEqual(
                            pipeline.calls,
                            [
                                (stage, expected_options)
                                for stage in ("preprocess", "run", "postprocess")
                            ],
                        )

    def test_builtin_revin_is_a_strict_boolean_in_cpu_and_pool(self):
        dataset = convert_tensor_to_tsblock(torch.ones(1, 4))
        for model_id, pipeline_type, shape in (
            ("timer_xl", TimerPipeline, (1, 2)),
            ("sundial", SundialPipeline, (1, 10, 2)),
        ):
            for loaded in (False, True):
                for value, expected in (("FaLsE", False), ("true", True), ("0", None)):
                    with self.subTest(model=model_id, loaded=loaded, revin=value):
                        pipeline = pipeline_type.__new__(pipeline_type)
                        pipeline.model_info = SimpleNamespace(model_id=model_id)
                        generate = MagicMock(return_value=torch.ones(shape))
                        pipeline.model = SimpleNamespace(generate=generate)
                        req = TForecastReq(
                            modelId=model_id,
                            inputData=dataset,
                            outputLength=2,
                            options={"revin": value},
                        )
                        response = self.run_pipeline(pipeline, loaded, req)
                        if expected is None:
                            self.assertNotEqual(response.status.code, 200)
                            self.assertIn(
                                "revin must be true or false", response.status.message
                            )
                            generate.assert_not_called()
                        else:
                            self.assertEqual(
                                response.status.code, 200, response.status.message
                            )
                            generate.assert_called_once()
                            self.assertIs(generate.call_args.kwargs["revin"], expected)

    def test_chronos2_integer_wire_options_in_cpu_and_pool(self):
        dataset = convert_tensor_to_tsblock(torch.ones(1, 4))
        for loaded in (False, True):
            with self.subTest(loaded=loaded):
                pipeline = Chronos2Pipeline.__new__(Chronos2Pipeline)
                pipeline.model_info = SimpleNamespace(model_id="chronos2")
                pipeline.model = SimpleNamespace(
                    chronos_config=SimpleNamespace(
                        context_length=256,
                        output_patch_size=2,
                        max_output_patches=4,
                        quantiles=[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9],
                    )
                )
                pipeline._predict_batch = MagicMock(return_value=[torch.ones(1, 9, 2)])
                req = TForecastReq(
                    modelId="chronos2",
                    inputData=dataset,
                    outputLength=2,
                    options={
                        "context_length": "2",
                        "batch_size": "3",
                        "max_output_patches": "1",
                        "output_patch_size": "ignored",
                    },
                )
                with patch.object(
                    Chronos2Dataset,
                    "convert_inputs",
                    wraps=Chronos2Dataset.convert_inputs,
                ) as convert:
                    response = self.run_pipeline(pipeline, loaded, req)
                self.assertEqual(response.status.code, 200, response.status.message)
                self.assertEqual(convert.call_args.kwargs["context_length"], 2)
                self.assertEqual(convert.call_args.kwargs["batch_size"], 3)
                self.assertEqual(convert.call_args.kwargs["output_patch_size"], 2)
                self.assertEqual(
                    pipeline._predict_batch.call_args.kwargs["max_output_patches"], 1
                )

                pipeline._predict_batch.reset_mock()
                for key, value in (
                    ("context_length", "2.5"),
                    ("batch_size", "0"),
                    ("max_output_patches", "-1"),
                ):
                    with self.subTest(option=key):
                        req.options = {key: value}
                        response = self.run_pipeline(pipeline, loaded, req)
                        self.assertNotEqual(response.status.code, 200)
                        self.assertIn(
                            f"{key} must be a positive integer", response.status.message
                        )
                pipeline._predict_batch.assert_not_called()

    def test_sampling_integer_wire_options_in_cpu_and_pool(self):
        dataset = convert_tensor_to_tsblock(torch.ones(1, 4))
        for model_id, pipeline_type in (
            ("sundial", SundialPipeline),
            ("toto", TotoPipeline),
        ):
            for loaded in (False, True):
                with self.subTest(model=model_id, loaded=loaded):
                    pipeline = pipeline_type.__new__(pipeline_type)
                    pipeline.model_info = SimpleNamespace(model_id=model_id)
                    options = {"num_samples": "2"}
                    if model_id == "sundial":
                        compute = MagicMock(return_value=torch.ones(1, 2, 2))
                        pipeline.model = SimpleNamespace(generate=compute)
                    else:
                        compute = MagicMock(
                            return_value=SimpleNamespace(mean=torch.ones(1, 2))
                        )
                        pipeline.model = SimpleNamespace(device=torch.device("cpu"))
                        pipeline._forecaster = SimpleNamespace(forecast=compute)
                        options["samples_per_batch"] = "1"
                    req = TForecastReq(
                        modelId=model_id,
                        inputData=dataset,
                        outputLength=2,
                        options=options,
                    )
                    response = self.run_pipeline(pipeline, loaded, req)
                    self.assertEqual(response.status.code, 200, response.status.message)
                    compute.assert_called_once()
                    for key, value in options.items():
                        self.assertEqual(compute.call_args.kwargs[key], int(value))

                    compute.reset_mock()
                    for key in options:
                        with self.subTest(option=key):
                            req.options = {**options, key: "0"}
                            response = self.run_pipeline(pipeline, loaded, req)
                            self.assertNotEqual(response.status.code, 200)
                            self.assertIn(
                                f"{key} must be a positive integer",
                                response.status.message,
                            )
                    compute.assert_not_called()

    def test_pool_preserves_multiple_targets_and_options(self):
        targets = torch.arange(8.0).reshape(2, 4)
        request = InferenceRequest(
            "r1",
            "chronos2",
            model_inputs=[{"targets": targets}],
            output_length=2,
            inference_attrs={"batch_size": 3},
        )
        pool = self.pool([request])
        pool._step()
        result = pool._finished_queue.get_nowait()
        self.assertIsNone(result.error)
        torch.testing.assert_close(
            result.get_final_output(), torch.tensor([[[3.0, 3.0], [7.0, 7.0]]])
        )
        actual_inputs, actual_options = pool._inference_pipeline.calls[0]
        torch.testing.assert_close(actual_inputs[0]["targets"], targets)
        self.assertEqual(actual_options["batch_size"], 3)

    def test_different_options_are_not_batched_together(self):
        requests = [
            InferenceRequest(
                str(i),
                "sundial",
                inputs=torch.ones(1, 1, 4),
                output_length=2,
                inference_attrs={"num_samples": i + 1},
            )
            for i in range(2)
        ]
        pool = self.pool(requests)
        pool._step()
        self.assertEqual(len(pool._inference_pipeline.calls), 2)
        self.assertEqual(pool._finished_queue.qsize(), 2)

    def test_matching_plain_requests_still_batch(self):
        requests = [
            InferenceRequest(
                str(i), "sundial", inputs=torch.ones(1, 1, 4), output_length=2
            )
            for i in range(2)
        ]
        pool = self.pool(requests)
        pool._step()
        self.assertEqual(len(pool._inference_pipeline.calls), 1)
        self.assertEqual(len(pool._inference_pipeline.calls[0][0]), 2)

    def test_host_staged_pipeline_keeps_all_inputs_on_cpu(self):
        request = InferenceRequest(
            "r",
            "chronos2",
            output_length=2,
            model_inputs=[{"targets": torch.ones(2, 4)}],
        )
        pool = self.pool([request])
        pool.device = torch.device("cuda")
        pool._inference_pipeline.input_device = torch.device("cpu")
        pool._backend.move_tensor = MagicMock(side_effect=lambda tensor, device: tensor)
        pool._build_batch_input_list([request])
        pool._backend.move_tensor.assert_called_once()
        self.assertEqual(
            pool._backend.move_tensor.call_args.args[1], torch.device("cpu")
        )

    def test_invalid_request_is_reported_without_stopping_worker(self):
        bad = InferenceRequest(
            "bad",
            "chronos2",
            output_length=2,
            model_inputs=[{"targets": torch.full((1, 4), float("inf"))}],
        )
        pool = self.pool([bad])
        pool._step()
        result = pool._finished_queue.get_nowait()
        self.assertIn("infinite values", result.error)
        good = InferenceRequest(
            "good", "chronos2", inputs=torch.ones(1, 1, 4), output_length=2
        )
        pool._request_scheduler = SimpleNamespace(schedule_step=lambda: [good])
        pool._step()
        self.assertIsNone(pool._finished_queue.get_nowait().error)

    def test_proxy_result_can_arrive_before_wait(self):
        proxy = InferenceRequestProxy("r")
        proxy.set_result("ready")
        self.assertEqual(proxy.wait_for_result(), "ready")

    def test_proxy_propagates_worker_error(self):
        proxy = InferenceRequestProxy("r")
        proxy.set_exception(ValueError("invalid input"))
        with self.assertRaisesRegex(ValueError, "invalid input"):
            proxy.wait_for_result()


if __name__ == "__main__":
    unittest.main()
