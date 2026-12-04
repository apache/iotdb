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
import collections
import contextlib
import dataclasses
import dis
import importlib
import inspect
import os
import random
import sys
import threading
import time
import types
from dataclasses import dataclass

import numpy
import torch

_COMPILER_LOCK = threading.RLock()


@dataclass(frozen=True)
class ExecutionOptions:
    compile: bool = False
    max_static_bytes: int = 268435456
    max_segments: int = 32
    max_state_backup_bytes: int = 1073741824

    def __post_init__(self):
        if (
            self.max_static_bytes < 1
            or self.max_segments < 1
            or self.max_state_backup_bytes < 1
        ):
            raise ValueError("execution limits must be positive")


class UnsupportedInput(Exception):
    pass


class ModelStateMutation(RuntimeError):
    pass


class ExecutionInstallError(Exception):
    pass


def _key(value):
    if isinstance(value, torch.Tensor):
        if type(value) is not torch.Tensor:
            raise UnsupportedInput("tensor subclass")
        if value.layout != torch.strided or value.requires_grad:
            raise UnsupportedInput("tensor layout or gradient")
        if value.is_floating_point() and value.dtype != torch.float32:
            raise UnsupportedInput("non-FP32 floating input")
        if value.is_complex():
            raise UnsupportedInput("complex input")
        return (
            "tensor",
            tuple(value.shape),
            tuple(value.stride()),
            str(value.dtype),
            str(value.device),
            value.storage_offset(),
        )
    if value is None or type(value) in (bool, int, str, bytes):
        return (type(value).__name__, value)
    if type(value) is float:
        return ("float", value.hex())
    if type(value) in (tuple, list):
        return (type(value).__name__, tuple(_key(item) for item in value))
    if type(value) is dict:
        return ("dict", tuple((_key(k), _key(v)) for k, v in value.items()))
    raise UnsupportedInput("unsupported argument type: " + type(value).__name__)


def _map_tensors(value, fn):
    if isinstance(value, torch.Tensor):
        return fn(value)
    if type(value) is tuple:
        return tuple(_map_tensors(item, fn) for item in value)
    if type(value) is list:
        return [_map_tensors(item, fn) for item in value]
    if type(value) is dict:
        return {key: _map_tensors(item, fn) for key, item in value.items()}
    if value is None or type(value) in (bool, int, float, str, bytes):
        return value
    raise UnsupportedInput("unsupported argument type: " + type(value).__name__)


def _tensor_list(value):
    tensors = []
    _map_tensors(value, lambda tensor: tensors.append(tensor) or tensor)
    return tensors


def _no_alias(tensors):
    seen = set()
    for tensor in tensors:
        identity = (str(tensor.device), tensor.untyped_storage().data_ptr())
        if identity in seen:
            raise UnsupportedInput("aliased tensor storage")
        seen.add(identity)


def _clone_inputs(args, kwargs, byte_limit):
    tensors = _tensor_list((args, kwargs))
    _no_alias(tensors)
    required = 0
    for tensor in tensors:
        if tensor.is_conj() or tensor.is_neg():
            raise UnsupportedInput("conjugate or negative tensor view")
        storage_size = tensor.storage_offset()
        if tensor.numel():
            storage_size += 1 + sum(
                (size - 1) * stride
                for size, stride in zip(tensor.shape, tensor.stride())
            )
        required += storage_size * tensor.element_size()
    if required > byte_limit:
        raise UnsupportedInput("preparation input byte limit exceeded")

    def clone(tensor):
        storage_size = tensor.storage_offset()
        if tensor.numel():
            storage_size += 1 + sum(
                (size - 1) * stride
                for size, stride in zip(tensor.shape, tensor.stride())
            )
        storage = torch.empty(storage_size, dtype=tensor.dtype, device=tensor.device)
        return storage.as_strided(
            tensor.shape, tensor.stride(), tensor.storage_offset()
        ).copy_(tensor)

    return _map_tensors((args, kwargs), clone)


def _assert_close(actual, expected):
    if type(actual) is not type(expected):
        raise AssertionError("output types differ")
    if isinstance(actual, torch.Tensor):
        torch.testing.assert_close(
            actual, expected, rtol=1e-4, atol=1e-3, equal_nan=True
        )
    elif dataclasses.is_dataclass(actual) and not isinstance(actual, type):
        if any(not field.init for field in dataclasses.fields(actual)):
            raise UnsupportedInput("dataclass output has non-init fields")
        for field in dataclasses.fields(actual):
            _assert_close(getattr(actual, field.name), getattr(expected, field.name))
    elif type(actual) in (tuple, list):
        if len(actual) != len(expected):
            raise AssertionError("output lengths differ")
        for left, right in zip(actual, expected):
            _assert_close(left, right)
    elif type(actual) is dict:
        if actual.keys() != expected.keys():
            raise AssertionError("output keys differ")
        for key in actual:
            _assert_close(actual[key], expected[key])
    elif actual is None or type(actual) in (bool, int, float, str, bytes):
        if actual != expected:
            raise AssertionError("output values differ")
    else:
        raise UnsupportedInput("unsupported output type: " + type(actual).__name__)


def _rng_snapshot():
    return (
        random.getstate(),
        numpy.random.get_state(),
        torch.random.get_rng_state(),
        [
            torch.cuda.get_rng_state(device)
            for device in range(torch.cuda.device_count())
        ],
    )


def _rng_equal(left, right):
    return (
        left[0] == right[0]
        and left[1][0] == right[1][0]
        and numpy.array_equal(left[1][1], right[1][1])
        and left[1][2:] == right[1][2:]
        and torch.equal(left[2], right[2])
        and len(left[3]) == len(right[3])
        and all(torch.equal(a, b) for a, b in zip(left[3], right[3]))
    )


def _audit_compiled_graph(graph):
    random_names = (
        "rand",
        "bernoulli",
        "multinomial",
        "normal",
        "poisson",
        "dropout",
        "rrelu",
    )
    identity_dropout_targets = (
        torch.nn.functional.dropout,
        torch.nn.functional.dropout1d,
        torch.nn.functional.dropout2d,
        torch.nn.functional.dropout3d,
        torch.nn.functional.alpha_dropout,
        torch.nn.functional.feature_alpha_dropout,
    )
    for node in graph.graph.nodes:
        if node.op == "call_function":
            name = getattr(node.target, "__name__", "").lower()
            tags = getattr(node.target, "tags", ())
            identity_dropout = False
            if any(node.target is target for target in identity_dropout_targets):
                try:
                    arguments = inspect.signature(node.target).bind(
                        *node.args, **node.kwargs
                    )
                    arguments.apply_defaults()
                    probability = arguments.arguments["p"]
                    training = arguments.arguments["training"]
                    inplace = arguments.arguments["inplace"]
                    identity_dropout = (
                        type(training) is bool
                        and type(probability) in (int, float)
                        and 0 <= probability <= 1
                        and inplace is False
                        and (training is False or probability == 0)
                    )
                except (TypeError, ValueError, KeyError):
                    pass
            if not identity_dropout and (
                name.startswith(random_names)
                or name in ("alpha_dropout", "feature_alpha_dropout")
                or torch.Tag.nondeterministic_seeded in tags
            ):
                raise UnsupportedInput("random compiled operation: " + str(node.target))
        values = torch.utils._pytree.tree_leaves(
            (node.args, node.kwargs, node.meta.get("example_value"))
        )
        for value in values:
            dtype = value.dtype if isinstance(value, torch.Tensor) else value
            if isinstance(dtype, torch.dtype) and dtype in (
                torch.float16,
                torch.bfloat16,
                torch.float64,
            ):
                raise UnsupportedInput("non-FP32 compiled intermediate: " + str(dtype))


@contextlib.contextmanager
def _preserve_rng():
    python_state = random.getstate()
    numpy_state = numpy.random.get_state()
    devices = (
        list(range(torch.cuda.device_count())) if torch.cuda.is_available() else []
    )
    try:
        with torch.random.fork_rng(devices=devices):
            yield
    finally:
        random.setstate(python_state)
        numpy.random.set_state(numpy_state)


def configure_fp32():
    torch.set_float32_matmul_precision("highest")
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.backends.cudnn.allow_tf32 = False
    torch.backends.cuda.enable_flash_sdp(False)
    torch.backends.cuda.enable_mem_efficient_sdp(False)
    torch.backends.cuda.enable_cudnn_sdp(False)
    torch.backends.cuda.enable_math_sdp(True)


def _fp32_enabled():
    return (
        torch.get_float32_matmul_precision() == "highest"
        and not torch.backends.cuda.matmul.allow_tf32
        and not torch.backends.cudnn.allow_tf32
        and not torch.backends.cuda.flash_sdp_enabled()
        and not torch.backends.cuda.mem_efficient_sdp_enabled()
        and not torch.backends.cuda.cudnn_sdp_enabled()
        and torch.backends.cuda.math_sdp_enabled()
        and not torch.is_autocast_enabled()
        and not torch.is_autocast_enabled("cpu")
        and os.environ.get("TORCH_ALLOW_TF32_CUBLAS_OVERRIDE", "0") != "1"
    )


def _triton_fp32_state(load=False):
    state = {
        "environment": os.environ.get("TRITON_F32_DEFAULT"),
        "effective": None,
        "error": None,
    }
    try:
        triton = sys.modules.get("triton")
        if triton is None and load:
            triton = importlib.import_module("triton")
        if triton is None:
            state["error"] = "Triton is not loaded"
        else:
            state["effective"] = triton.knobs.language.fp32_default
    except Exception as error:
        state["error"] = type(error).__name__ + ": " + str(error)
    return state


def _require_triton_ieee():
    state = _triton_fp32_state(load=True)
    if state["error"] or state["environment"] != "ieee" or state["effective"] != "ieee":
        raise UnsupportedInput(
            "Triton FP32 requires environment and effective knob ieee: " + repr(state)
        )


class FP32Execution:
    def __init__(self, model, options):
        self.model = model
        self.options = options
        self.original_forward = model.forward
        try:
            self.__signature__ = inspect.signature(self.original_forward)
        except (TypeError, ValueError) as error:
            raise ExecutionInstallError(
                "forward signature cannot be preserved"
            ) from error
        self.__wrapped__ = self.original_forward
        self.lock = threading.RLock()
        self.entries = {}
        self.failures = {}
        self.stats = collections.Counter()
        self.events = collections.deque(maxlen=64)
        self.preparing = False
        self.weight_dtypes = sorted({str(p.dtype) for p in model.parameters()})
        self.buffer_dtypes = sorted({str(p.dtype) for p in model.buffers()})
        self.input_dtypes = collections.Counter()
        self.weight_dtype_counts = collections.Counter(
            str(p.dtype) for p in model.parameters()
        )
        self.buffer_dtype_counts = collections.Counter(
            str(p.dtype) for p in model.buffers()
        )
        self.inductor_options = {}

    def _event(self, stage, error):
        self.stats[stage] += 1
        self.events.append(
            {"stage": stage, "type": type(error).__name__, "message": str(error)}
        )

    def snapshot(self):
        with self.lock:
            return {
                "counts": dict(self.stats),
                "events": list(self.events),
                "prepared_entries": len(self.entries),
                "prepared_signatures": [repr(key) for key in self.entries],
                "blacklisted_entries": len(self.failures),
                "failed_signatures": [
                    {"signature": repr(key), **details}
                    for key, details in self.failures.items()
                ],
                "weight_dtypes": self.weight_dtypes,
                "buffer_dtypes": self.buffer_dtypes,
                "input_dtype_counts": dict(self.input_dtypes),
                "weight_dtype_counts": dict(self.weight_dtype_counts),
                "buffer_dtype_counts": dict(self.buffer_dtype_counts),
                "inductor_options": dict(self.inductor_options),
                "precision": {
                    "matmul": torch.get_float32_matmul_precision(),
                    "cuda_allow_tf32": torch.backends.cuda.matmul.allow_tf32,
                    "cudnn_allow_tf32": torch.backends.cudnn.allow_tf32,
                    "flash_sdp": torch.backends.cuda.flash_sdp_enabled(),
                    "mem_efficient_sdp": torch.backends.cuda.mem_efficient_sdp_enabled(),
                    "cudnn_sdp": torch.backends.cuda.cudnn_sdp_enabled(),
                    "math_sdp": torch.backends.cuda.math_sdp_enabled(),
                    "tf32_override": os.environ.get("TORCH_ALLOW_TF32_CUBLAS_OVERRIDE"),
                    "triton_fp32_default": _triton_fp32_state(),
                },
                "options": vars(self.options).copy(),
            }

    def _eligible(self, args, kwargs):
        if (
            not _fp32_enabled()
            or torch.is_grad_enabled()
            or any(module.training for module in self.model.modules())
        ):
            raise UnsupportedInput("precision, grad mode, or model training state")
        tensors = _tensor_list((args, kwargs))
        if len(tensors) > 256:
            raise UnsupportedInput("too many input tensors")
        self.input_dtypes.update(str(tensor.dtype) for tensor in tensors)
        if not tensors or any(tensor.device.type != "cuda" for tensor in tensors):
            raise UnsupportedInput("inputs must be CUDA tensors")
        devices = {tensor.device for tensor in tensors}
        for tensor in list(self.model.parameters()) + list(self.model.buffers()):
            if tensor.device not in devices:
                raise UnsupportedInput("model device differs from inputs")
            if tensor.is_floating_point() and tensor.dtype != torch.float32:
                raise UnsupportedInput("non-FP32 floating model state")
            if tensor.is_complex():
                raise UnsupportedInput("complex model state")
        if len(devices) != 1:
            raise UnsupportedInput("multiple CUDA devices")
        _require_triton_ieee()
        return _key((args, kwargs))

    def _check_preparation_code(self):
        forbidden = {
            "STORE_GLOBAL",
            "DELETE_GLOBAL",
            "STORE_ATTR",
            "DELETE_ATTR",
            "STORE_SUBSCR",
            "DELETE_SUBSCR",
        }
        mutation_methods = {
            "append",
            "extend",
            "insert",
            "pop",
            "remove",
            "clear",
            "update",
            "setdefault",
            "setattr",
            "delattr",
        }
        for name, module in self.model.named_modules():
            if type(module).__call__ is not torch.nn.Module.__call__:
                raise UnsupportedInput(
                    "preparation rejects custom module call: " + name
                )
            for key, value in module.__dict__.items():
                if "hook" in key and value:
                    raise UnsupportedInput("preparation rejects module hooks: " + name)
            function = self.original_forward if module is self.model else module.forward
            function = getattr(function, "__func__", function)
            if not isinstance(function, types.FunctionType):
                raise UnsupportedInput("unauditable preparation forward: " + name)
            pending = [function]
            seen = set()
            while pending:
                function = pending.pop()
                if function in seen:
                    continue
                seen.add(function)
                wrapped = getattr(function, "__wrapped__", None)
                if isinstance(wrapped, types.FunctionType):
                    pending.append(wrapped)
                instructions = list(dis.get_instructions(function))
                line = function.__code__.co_firstlineno
                for index, instruction in enumerate(instructions):
                    line = instruction.starts_line or line
                    location = (
                        f"module={name or '<root>'} function={function.__qualname__} "
                        f"file={function.__code__.co_filename}:{line} opcode={instruction.opname}"
                    )
                    if instruction.opname in forbidden or (
                        instruction.opname in ("STORE_DEREF", "DELETE_DEREF")
                        and instruction.argval in function.__code__.co_freevars
                    ):
                        raise UnsupportedInput(
                            "preparation rejects Python write: " + location
                        )
                    if instruction.opname == "IMPORT_NAME":
                        imported = sys.modules.get(instruction.argval)
                        prefix = instructions[max(0, index - 2) : index]
                        if (
                            not isinstance(imported, types.ModuleType)
                            or len(prefix) != 2
                            or any(item.opname != "LOAD_CONST" for item in prefix)
                            or prefix[0].argval != 0
                            or (
                                prefix[1].argval
                                and any(
                                    item == "*" or item not in vars(imported)
                                    for item in prefix[1].argval
                                )
                            )
                        ):
                            raise UnsupportedInput(
                                "preparation rejects unsafe import: " + location
                            )
                    if instruction.opname in (
                        "LOAD_METHOD",
                        "LOAD_ATTR",
                        "LOAD_GLOBAL",
                    ):
                        member = instruction.argval
                        if member in mutation_methods or (
                            member.endswith("_") and not member.startswith("_")
                        ):
                            raise UnsupportedInput(
                                "preparation rejects possible mutation: "
                                + member
                                + " "
                                + location
                            )
                        if (
                            instruction.opname in ("LOAD_METHOD", "LOAD_ATTR")
                            and index
                            and instructions[index - 1].opname == "LOAD_FAST"
                            and instructions[index - 1].argval
                            == function.__code__.co_varnames[0]
                        ):
                            candidate = inspect.getattr_static(
                                type(module), member, None
                            )
                            if isinstance(candidate, types.FunctionType):
                                pending.append(candidate)

    @contextlib.contextmanager
    def _protect_model_state(self):
        tensors = list(self.model.named_parameters()) + list(self.model.named_buffers())
        size = 0
        for name, tensor in tensors:
            if tensor.layout != torch.strided or tensor.is_quantized:
                raise UnsupportedInput("unsupported model state tensor: " + name)
            if tensor.numel():
                span = 1 + sum(
                    (length - 1) * stride
                    for length, stride in zip(tensor.shape, tensor.stride())
                )
                size += max(tensor.numel(), span) * tensor.element_size()
        if size > self.options.max_state_backup_bytes:
            raise UnsupportedInput("model state backup byte limit exceeded")
        backup = []
        for name, tensor in tensors:
            try:
                version = tensor._version
            except RuntimeError as error:
                raise UnsupportedInput("model state has no version counter") from error
            metadata = (
                tensor.device,
                tensor.stride(),
                tensor.storage_offset(),
                tensor.data_ptr(),
            )
            backup.append(
                (name, tensor, tensor.detach().to("cpu", copy=True), version, metadata)
            )

        def verify():
            current = list(self.model.named_parameters()) + list(
                self.model.named_buffers()
            )
            if len(current) != len(backup) or any(
                name != saved_name or tensor is not saved_tensor
                for (name, tensor), (saved_name, saved_tensor, _, _, _) in zip(
                    current, backup
                )
            ):
                raise RuntimeError("model state structure changed during preparation")
            changed = []
            for name, tensor, saved, version, metadata in backup:
                if (
                    tensor.shape != saved.shape
                    or tensor.dtype != saved.dtype
                    or (
                        tensor.device,
                        tensor.stride(),
                        tensor.storage_offset(),
                        tensor.data_ptr(),
                    )
                    != metadata
                ):
                    raise RuntimeError(
                        "model state metadata changed during preparation: " + name
                    )
                value = tensor.detach().to("cpu", copy=True)
                value_changed = not torch.equal(
                    value.contiguous().reshape(-1).view(torch.uint8),
                    saved.contiguous().reshape(-1).view(torch.uint8),
                )
                if value_changed or tensor._version != version:
                    changed.append((name, tensor, saved, value_changed))
            if changed:
                with torch.no_grad():
                    for _, tensor, saved, value_changed in changed:
                        if value_changed:
                            tensor.copy_(saved)
                error = ModelStateMutation(
                    "model tensor state changed during preparation: "
                    + ", ".join(name for name, _, _, _ in changed)
                )
                self._event("state_mutation", error)
                raise error

        try:
            yield verify
        except ModelStateMutation:
            raise
        except BaseException:
            try:
                verify()
            except ModelStateMutation:
                pass
            raise
        else:
            verify()

    def _blacklist(self, key, stage, error):
        self._event(stage, error)
        self.failures[key] = {
            "stage": stage,
            "type": type(error).__name__,
            "message": str(error),
        }

    def _compile(self):
        import torch._inductor

        options = dict(torch._inductor.list_mode_options("default", dynamic=False))
        options.update(
            {
                "triton.cudagraphs": False,
                "use_fast_math": False,
                "cuda.use_fast_math": False,
                "compile_threads": 1,
                "force_disable_caches": True,
            }
        )
        owner = self
        segment_count = 0

        def backend(graph, inputs):
            nonlocal segment_count
            _require_triton_ieee()
            if segment_count >= owner.options.max_segments:
                raise UnsupportedInput("compiled segment limit exceeded")
            segment_count += 1
            owner.stats["compiler_graphs"] += 1
            _audit_compiled_graph(graph)
            with torch._inductor.config.patch(options):
                effective = {}
                for name in options:
                    value = torch._inductor.config
                    for part in name.split("."):
                        value = getattr(value, part)
                    effective[name] = value
                if any(effective[name] != options[name] for name in effective):
                    raise UnsupportedInput(
                        "Inductor precision/options override: " + str(effective)
                    )
                owner.inductor_options = effective
                compiled_graph = torch._inductor.compile(graph, inputs, options=options)
                _require_triton_ieee()
            owner.stats["compiled_segments_built"] += 1

            def tracked(*args):
                try:
                    _require_triton_ieee()
                except UnsupportedInput as error:
                    owner._event("triton_precision_error", error)
                    raise
                owner.stats["compiled_segment_executions"] += 1
                return compiled_graph(*args)

            return tracked

        start = time.perf_counter()
        try:
            compiled = torch.compile(
                self.original_forward, backend=backend, fullgraph=False, dynamic=False
            )
        except Exception as error:
            self._event("compile_construction_error", error)
            raise
        finally:
            self.stats["compile_construction_seconds"] += time.perf_counter() - start
        self.stats["compiled_objects"] += 1
        return compiled

    def _prepare_one(self, key, args, kwargs):
        if key in self.entries or key in self.failures:
            return
        if self.entries or self.failures:
            self.stats["admission_full"] += 1
            return
        try:
            self._check_preparation_code()
            with self._protect_model_state() as verify_state:
                self._prepare_guarded(key, args, kwargs, verify_state)
        except UnsupportedInput as error:
            self.entries.pop(key, None)
            self._blacklist(key, "admission_rejected", error)

    def _prepare_guarded(self, key, args, kwargs, verify_state):
        started = time.perf_counter()
        try:
            reference_args, reference_kwargs = _clone_inputs(
                args, kwargs, self.options.max_static_bytes
            )
            candidate_args, candidate_kwargs = _clone_inputs(
                args, kwargs, self.options.max_static_bytes
            )
        except UnsupportedInput as error:
            self._blacklist(key, "admission_rejected", error)
            return
        with _preserve_rng():
            reference = self._state_checked_call(
                verify_state, self.original_forward, *reference_args, **reference_kwargs
            )
            reference_rng = _rng_snapshot()
        try:
            compiled = self._compile()
        except Exception as error:
            self._blacklist(key, "compile_failure", error)
        else:
            compile_started = time.perf_counter()
            try:
                before = self.stats["compiler_graphs"]
                executed_before = self.stats["compiled_segment_executions"]
                breaks_before = dict(torch._dynamo.utils.counters["graph_break"])
                with _preserve_rng(), torch._dynamo.config.patch(suppress_errors=False):
                    actual = self._state_checked_call(
                        verify_state, compiled, *candidate_args, **candidate_kwargs
                    )
                    compiled_rng = _rng_snapshot()
                if (
                    self.stats["compiler_graphs"] == before
                    or self.stats["compiled_segment_executions"] == executed_before
                ):
                    raise UnsupportedInput("no compiled segment executed")
                for reason, count in torch._dynamo.utils.counters[
                    "graph_break"
                ].items():
                    delta = count - breaks_before.get(reason, 0)
                    if delta:
                        self.stats["graph_breaks"] += delta
                        self.events.append(
                            {
                                "stage": "graph_break",
                                "type": "GraphBreak",
                                "message": str(reason),
                                "count": delta,
                            }
                        )
                _assert_close(actual, reference)
                if not _rng_equal(reference_rng, compiled_rng):
                    raise UnsupportedInput(
                        "compiled RNG progression differs from eager"
                    )
            except (
                torch._dynamo.exc.BackendCompilerFailed,
                torch._dynamo.exc.Unsupported,
                UnsupportedInput,
                AssertionError,
            ) as error:
                if isinstance(error, torch._dynamo.exc.Unsupported):
                    self.stats["graph_break_or_unsupported"] += 1
                self._blacklist(key, "compile_failure", error)
            else:
                self.entries[key] = compiled
                self.stats["compile_success"] += 1
            finally:
                self.stats["compile_first_call_seconds"] += (
                    time.perf_counter() - compile_started
                )
        self.stats["prepare_seconds"] += time.perf_counter() - started

    @staticmethod
    def _state_checked_call(verify_state, function, *args, **kwargs):
        try:
            result = function(*args, **kwargs)
        except BaseException:
            try:
                verify_state()
            except ModelStateMutation:
                pass
            raise
        verify_state()
        return result

    @contextlib.contextmanager
    def prepare_calls(self):
        with self.lock, _COMPILER_LOCK, _preserve_rng():
            if self.preparing:
                raise RuntimeError("nested prepare_calls is unsupported")
            self.preparing = True
            try:
                yield self
            finally:
                self.preparing = False

    def prepare_forward(self, *args, **kwargs):
        with self.prepare_calls():
            return self(*args, **kwargs)

    def __call__(self, *args, **kwargs):
        with self.lock:
            self.stats["calls"] += 1
            if not self.preparing and _fp32_enabled() and not torch.is_grad_enabled():
                missing = False
                try:
                    tensors = _tensor_list((args, kwargs))
                    if (
                        tensors
                        and len(tensors) <= 256
                        and all(tensor.device.type == "cuda" for tensor in tensors)
                    ):
                        key = _key((args, kwargs))
                        missing = key not in self.entries
                except UnsupportedInput:
                    pass
                if missing:
                    self.input_dtypes.update(str(tensor.dtype) for tensor in tensors)
                    self.stats["online_calls"] += 1
                    self.stats["cache_miss"] += 1
                    return self.original_forward(*args, **kwargs)
            try:
                key = self._eligible(args, kwargs)
            except UnsupportedInput as error:
                if not self.preparing:
                    self.stats["online_calls"] += 1
                self._event("ineligible", error)
                return self.original_forward(*args, **kwargs)
            if self.preparing:
                self._prepare_one(key, args, kwargs)
                return self.original_forward(*args, **kwargs)
            self.stats["online_calls"] += 1
            compiled = self.entries.get(key)
            if compiled is None:
                self.stats["cache_miss"] += 1
                return self.original_forward(*args, **kwargs)
            self.stats["cache_hit"] += 1
            before = self.stats["compiled_segment_executions"]
            with _COMPILER_LOCK, torch.compiler.set_stance("eager_on_recompile"):
                result = compiled(*args, **kwargs)
            if self.stats["compiled_segment_executions"] > before:
                self.stats["compiled_calls"] += 1
            else:
                self.stats["compiled_guard_eager_calls"] += 1
            return result


def install_fp32_execution(model, options):
    if not options.compile:
        return None
    configure_fp32()
    execution = FP32Execution(model, options)
    try:
        model.forward = execution
        if model.forward is not execution:
            raise TypeError("forward replacement was not retained")
        model._ainode_execution = execution
    except (AttributeError, RuntimeError, TypeError) as error:
        execution._event("installation_failure", error)
        try:
            model.forward = execution.original_forward
        except (AttributeError, RuntimeError, TypeError):
            pass
        raise ExecutionInstallError(f"{type(error).__name__}: {error}") from error
    return execution
