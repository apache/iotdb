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
import functools
import inspect
import os
import sys
import types
import unittest
from dataclasses import dataclass
from unittest.mock import patch

import torch

from iotdb.ainode.core.model.fp32_execution import (
    ExecutionOptions,
    ModelStateMutation,
    UnsupportedInput,
    _fp32_enabled,
    configure_fp32,
    install_fp32_execution,
)


@dataclass
class Output:
    prediction: torch.Tensor
    extra: tuple = ()


class Model(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.weight = torch.nn.Parameter(torch.ones(()))
        self.label = "preserved"

    def forward(self, value, scale=1, auxiliary=None):
        if scale < 0:
            raise ValueError("invalid scale")
        result = value * self.weight * scale
        if auxiliary is not None:
            result = result + auxiliary
        return Output(result, (result.clone(), None))

    def generate(self, value):
        return self(value, scale=2)


class BranchModel(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.weight = torch.nn.Parameter(torch.ones(()))
        self.offset = 1

    def forward(self, value):
        scaled = value * self.weight + self.offset
        if value.sum().item() < 0:
            raise ValueError("negative input")
        return scaled


class StatefulModel(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.calls = 0

    def forward(self, value):
        self.calls += 1
        return value + self.calls


def mutate_hidden_buffer(model):
    model.running.add_(1)


class IndirectMutationModel(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.register_buffer("running", torch.zeros(()))

    def forward(self, value):
        mutate_hidden_buffer(self)
        return value + self.running


class EvalDropoutModel(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.dropout = torch.nn.Dropout(p=0.4)

    def forward(self, value):
        return self.dropout(value * 2) + 1


class FunctionalDropoutModel(torch.nn.Module):
    def forward(self, value, training, probability=0.4):
        return (
            torch.nn.functional.dropout(value * 2, p=probability, training=training) + 1
        )


class FP32ExecutionTest(unittest.TestCase):
    def test_preparation_audit_distinguishes_local_cell_and_external_closure(self):
        class LocalCell(torch.nn.Module):
            def forward(self, value):
                local = 2

                def read():
                    return local

                return value * read()

        state = 0

        class ClosureWrite(torch.nn.Module):
            def forward(self, value):
                nonlocal state
                state += 1
                return value

        install_fp32_execution(
            LocalCell().eval(), ExecutionOptions(compile=True)
        )._check_preparation_code()
        backend = install_fp32_execution(
            ClosureWrite().eval(), ExecutionOptions(compile=True)
        )
        with self.assertRaises(UnsupportedInput) as rejected:
            backend._check_preparation_code()
        message = str(rejected.exception)
        for part in ("module=<root>", "ClosureWrite.forward", __file__, "STORE_DEREF"):
            self.assertIn(part, message)

    def test_preparation_audit_loaded_import_and_wrapped_forward(self):
        import math

        class LoadedImport(torch.nn.Module):
            def forward(self, value):
                import math

                return value * math.pi

            def pi(self):
                self.changed = True

        def decorate(function):
            @functools.wraps(function)
            def wrapper(self, value):
                return function(self, value)

            return wrapper

        class WrappedWrite(torch.nn.Module):
            @decorate
            def forward(self, value):
                self.changed = True
                return value

        self.assertIsNotNone(math.pi)
        install_fp32_execution(
            LoadedImport().eval(), ExecutionOptions(compile=True)
        )._check_preparation_code()
        backend = install_fp32_execution(
            WrappedWrite().eval(), ExecutionOptions(compile=True)
        )
        with self.assertRaisesRegex(
            UnsupportedInput, "WrappedWrite.forward.*STORE_ATTR"
        ):
            backend._check_preparation_code()

    def test_preparation_audit_rejects_unloaded_import(self):
        class UnknownImport(torch.nn.Module):
            def forward(self, value):
                import ainode_unloaded_preparation_test_module

                return value

        backend = install_fp32_execution(
            UnknownImport().eval(), ExecutionOptions(compile=True)
        )
        with self.assertRaisesRegex(
            UnsupportedInput, "UnknownImport.forward.*IMPORT_NAME"
        ):
            backend._check_preparation_code()

    def test_fp32_policy_enables_only_math_attention(self):
        configure_fp32()
        self.assertTrue(_fp32_enabled())
        self.assertTrue(torch.backends.cuda.math_sdp_enabled())
        self.assertFalse(torch.backends.cuda.flash_sdp_enabled())
        self.assertFalse(torch.backends.cuda.mem_efficient_sdp_enabled())
        self.assertFalse(torch.backends.cuda.cudnn_sdp_enabled())
        try:
            torch.backends.cuda.enable_mem_efficient_sdp(True)
            self.assertFalse(_fp32_enabled())
        finally:
            configure_fp32()

    def test_default_compile_uses_strict_inductor_options(self):
        model = Model().eval()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        with patch("torch.compile", return_value=None) as compile_mock:
            backend._compile()
        compile_backend = compile_mock.call_args.kwargs["backend"]
        graph = torch.fx.symbolic_trace(lambda value: value + 1)
        value = torch.ones(2)
        with patch("torch._inductor.compile", return_value=graph), patch(
            "iotdb.ainode.core.model.fp32_execution._require_triton_ieee"
        ):
            compiled = compile_backend(graph, [value])
            self.assertTrue(torch.equal(compiled(value), value + 1))
        self.assertFalse(backend.inductor_options["triton.cudagraphs"])
        self.assertFalse(backend.inductor_options["use_fast_math"])
        self.assertFalse(backend.inductor_options["cuda.use_fast_math"])
        self.assertEqual(backend.inductor_options["compile_threads"], 1)
        self.assertTrue(backend.inductor_options["force_disable_caches"])

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_triton_environment_and_effective_override_each_reject_optimization(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        language = types.SimpleNamespace(fp32_default="tf32")
        fake_triton = types.SimpleNamespace(
            knobs=types.SimpleNamespace(language=language)
        )
        with patch.dict(sys.modules, {"triton": fake_triton}), patch.dict(
            os.environ, {"TRITON_F32_DEFAULT": "ieee"}
        ), torch.no_grad():
            self.assertTrue(
                torch.equal(backend.prepare_forward(value).prediction, value)
            )
            language.fp32_default = "ieee"
            os.environ["TRITON_F32_DEFAULT"] = "tf32"
            self.assertTrue(
                torch.equal(backend.prepare_forward(value).prediction, value)
            )
        stats = backend.snapshot()
        self.assertEqual(stats["counts"].get("compiled_objects", 0), 0)
        self.assertEqual(stats["counts"].get("ineligible", 0), 2)
        self.assertIn("Triton FP32 requires", str(stats["events"]))

    def test_cpu_fallback_keeps_model_attributes_generate_and_errors(self):
        model = Model().eval()
        signature = inspect.signature(model.forward)
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2)
        with torch.no_grad():
            self.assertTrue(torch.equal(model.generate(value).prediction, value * 2))
            with self.assertRaisesRegex(ValueError, "invalid scale"):
                model(value, scale=-1)
        self.assertEqual(model.label, "preserved")
        self.assertEqual(inspect.signature(model.forward), signature)
        self.assertEqual(backend.snapshot()["counts"]["ineligible"], 2)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_compile_requires_explicit_prepare_and_new_shapes_remain_eager(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        with torch.no_grad():
            model(value, scale=2)
            self.assertEqual(backend.snapshot()["counts"].get("compiled_objects", 0), 0)
            with backend.prepare_calls():
                model.generate(value)
            self.assertGreater(
                backend.snapshot()["counts"].get("compile_success", 0), 0
            )
            self.assertTrue(torch.equal(model.generate(value).prediction, value * 2))
            self.assertEqual(backend.snapshot()["counts"]["compiled_calls"], 1)
            model(torch.ones(3, device="cuda"), scale=2)
            self.assertEqual(backend.snapshot()["counts"]["compiled_objects"], 1)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_eval_dropout_module_prepares_and_runs_compiled_segment(self):
        model = EvalDropoutModel().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.arange(32, dtype=torch.float32, device="cuda")
        with torch.no_grad():
            backend.prepare_forward(value)
            self.assertGreater(
                backend.snapshot()["counts"].get("compile_success", 0), 0
            )
            result = model(value)
        self.assertTrue(torch.equal(result, value * 2 + 1))
        self.assertGreater(backend.snapshot()["counts"].get("compiled_calls", 0), 0)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_functional_dropout_training_key_and_random_fallback(self):
        model = FunctionalDropoutModel().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        random_model = FunctionalDropoutModel().eval().cuda()
        random_backend = install_fp32_execution(
            random_model, ExecutionOptions(compile=True)
        )
        value = torch.ones(128, device="cuda")
        with torch.no_grad():
            backend.prepare_forward(value, training=False)
            self.assertGreater(
                backend.snapshot()["counts"].get("compile_success", 0), 0
            )
            self.assertTrue(torch.equal(model(value, training=False), value * 2 + 1))
            before = backend.snapshot()["counts"].get("compiled_calls", 0)
            state = torch.cuda.get_rng_state()
            eager = backend.original_forward(value, training=True)
            after_eager = torch.cuda.get_rng_state()
            torch.cuda.set_rng_state(state)
            actual = model(value, training=True)
            self.assertTrue(torch.equal(actual, eager))
            self.assertTrue(torch.equal(torch.cuda.get_rng_state(), after_eager))
            self.assertEqual(
                backend.snapshot()["counts"].get("compiled_calls", 0), before
            )
            random_backend.prepare_forward(value, training=True)
            self.assertTrue(torch.equal(torch.cuda.get_rng_state(), after_eager))
        self.assertGreater(backend.snapshot()["counts"].get("cache_miss", 0), 0)
        random_stats = random_backend.snapshot()
        self.assertEqual(random_stats["counts"]["compile_failure"], 1)
        self.assertEqual(random_stats["prepared_entries"], 0)
        self.assertIn("random compiled operation", str(random_stats["events"]))

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_zero_probability_training_dropout_is_compiled(self):
        model = FunctionalDropoutModel().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(32, device="cuda")
        with torch.no_grad():
            backend.prepare_forward(value, training=True, probability=0.0)
            self.assertGreater(
                backend.snapshot()["counts"].get("compile_success", 0), 0
            )
            result = model(value, training=True, probability=0.0)
        self.assertTrue(torch.equal(result, value * 2 + 1))
        self.assertGreater(backend.snapshot()["counts"].get("compiled_calls", 0), 0)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_single_signature_distinguishes_scalar_and_auxiliary_arguments(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        auxiliary = torch.full_like(value, 3)
        with torch.no_grad(), backend.prepare_calls():
            model(value, scale=2, auxiliary=auxiliary)
            model(value, scale=1, auxiliary=auxiliary)
            model(value, scale=2)
        with torch.no_grad():
            result = model(value, scale=2, auxiliary=auxiliary)
            self.assertTrue(torch.equal(result.prediction, value * 5))
            self.assertTrue(torch.equal(result.extra[0], value * 5))
            self.assertTrue(
                torch.equal(
                    model(value, scale=1, auxiliary=auxiliary).prediction, value * 4
                )
            )
            self.assertTrue(torch.equal(model(value, scale=2).prediction, value * 2))
        stats = backend.snapshot()
        self.assertEqual(stats["prepared_entries"], 1)
        self.assertEqual(stats["counts"]["admission_full"], 2)
        self.assertEqual(stats["counts"]["compiled_calls"], 1)
        self.assertEqual(stats["counts"]["cache_miss"], 2)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_unknown_signature_skips_model_scan_and_preserves_forward_error(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        with torch.no_grad(), patch.object(
            model, "modules", side_effect=AssertionError("unexpected model scan")
        ), patch.object(
            model, "parameters", side_effect=AssertionError("unexpected parameter scan")
        ), patch.object(
            model, "buffers", side_effect=AssertionError("unexpected buffer scan")
        ):
            self.assertTrue(torch.equal(model(value).prediction, value))
            with self.assertRaisesRegex(ValueError, "invalid scale"):
                model(value, scale=-1)
        stats = backend.snapshot()
        self.assertEqual(stats["counts"]["online_calls"], 2)
        self.assertEqual(stats["counts"]["cache_miss"], 2)
        self.assertIn("torch.float32", stats["input_dtype_counts"])

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_prepared_signature_still_checks_model_training_state(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        with torch.no_grad():
            backend.prepare_forward(value)
            self.assertEqual(backend.snapshot()["prepared_entries"], 1)
            model.train()
            self.assertTrue(torch.equal(model(value).prediction, value))
        stats = backend.snapshot()["counts"]
        self.assertEqual(stats["ineligible"], 1)
        self.assertEqual(stats.get("cache_hit", 0), 0)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_lazy_compiler_failure_and_real_business_error(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")

        def failing_compile(*args, **kwargs):
            def run(*args, **kwargs):
                raise torch._dynamo.exc.Unsupported("lazy compiler failure")

            return run

        with patch(
            "torch.compile", side_effect=failing_compile
        ) as compile_mock, torch.no_grad():
            with self.assertRaisesRegex(ValueError, "invalid scale"):
                backend.prepare_forward(value, scale=-1)
            backend.prepare_forward(value)
            backend.prepare_forward(value, scale=2)
            self.assertTrue(torch.equal(model(value).prediction, value))
            compile_mock.assert_called_once()
        stats = backend.snapshot()
        self.assertEqual(stats["blacklisted_entries"], 1)
        self.assertEqual(stats["prepared_entries"], 0)
        self.assertEqual(stats["counts"]["admission_full"], 1)
        self.assertEqual(stats["counts"]["compile_failure"], 1)
        self.assertIn("lazy compiler failure", str(stats["events"]))

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_partial_compile_guard_miss_does_not_compile_and_business_error_survives(
        self,
    ):
        model = BranchModel().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        with torch.no_grad():
            backend.prepare_forward(value)
            self.assertGreater(
                backend.snapshot()["counts"].get("compile_success", 0), 0
            )
            before = backend.snapshot()["counts"]["compiler_graphs"]
            model.offset = 2
            self.assertTrue(torch.equal(model(value), value + 2))
            with self.assertRaisesRegex(ValueError, "negative input"):
                model(-value)
        self.assertEqual(backend.snapshot()["counts"]["compiler_graphs"], before)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_stateful_forward_runs_only_once_on_rejected_preparation(self):
        model = StatefulModel().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        with torch.no_grad():
            result = backend.prepare_forward(value)
        self.assertEqual(model.calls, 1)
        self.assertTrue(torch.equal(result, value + 1))
        self.assertEqual(backend.snapshot()["counts"]["admission_rejected"], 1)
        self.assertEqual(backend.snapshot()["counts"].get("compiled_objects", 0), 0)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_indirect_buffer_mutation_is_restored_and_aborts_before_retry(self):
        model = IndirectMutationModel().eval().cuda()
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        value = torch.ones(2, device="cuda")
        with torch.no_grad(), self.assertRaisesRegex(ModelStateMutation, "running"):
            backend.prepare_forward(value)
        self.assertEqual(model.running.item(), 0)
        self.assertEqual(backend.snapshot()["counts"]["state_mutation"], 1)
        self.assertEqual(backend.snapshot()["counts"].get("compiled_objects", 0), 0)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_preparation_rejects_hooks_before_extra_forward(self):
        model = Model().eval().cuda()
        observed = []
        handle = model.register_forward_hook(lambda *args: observed.append(1))
        backend = install_fp32_execution(model, ExecutionOptions(compile=True))
        try:
            with torch.no_grad(), backend.prepare_calls():
                model(torch.ones(2, device="cuda"))
        finally:
            handle.remove()
        self.assertEqual(observed, [1])
        self.assertEqual(backend.snapshot()["counts"]["admission_rejected"], 1)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_backup_limit_rejects_probe_and_keeps_original_behavior(self):
        model = Model().eval().cuda()
        backend = install_fp32_execution(
            model, ExecutionOptions(compile=True, max_state_backup_bytes=1)
        )
        value = torch.ones(2, device="cuda")
        with torch.no_grad():
            result = backend.prepare_forward(value)
        self.assertTrue(torch.equal(result.prediction, value))
        self.assertEqual(backend.snapshot()["counts"]["admission_rejected"], 1)
        self.assertIn("backup byte limit", str(backend.snapshot()["events"]))


if __name__ == "__main__":
    unittest.main()
