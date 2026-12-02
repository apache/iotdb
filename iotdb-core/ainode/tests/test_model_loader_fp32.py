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
import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import patch

import torch

from iotdb.ainode.core.model import fp32_execution, model_loader
from iotdb.ainode.core.model.model_constants import ModelCategory


class ModelLoaderFP32Test(unittest.TestCase):
    def setUp(self):
        patches = ExitStack()
        self.addCleanup(patches.close)
        patches.enter_context(patch.dict(os.environ, {"AINODE_FP32_EXECUTION": ""}))
        self.install = patches.enter_context(
            patch.object(fp32_execution, "install_fp32_execution")
        )
        self.compile = patches.enter_context(patch.object(torch, "compile"))
        patches.enter_context(
            patch.object(model_loader, "get_model_path", return_value="models")
        )
        self.pt_info = SimpleNamespace(
            model_id="local-model",
            model_type="pt",
            auto_map=None,
            hub_mixin_cls="",
            category=ModelCategory.BUILTIN,
        )

    def test_pt_default_and_legacy_acceleration(self):
        model = torch.nn.Linear(1, 1)
        compiled_model = torch.nn.Linear(1, 1)
        self.compile.return_value = compiled_model
        with (
            patch.object(model_loader.os.path, "exists", return_value=True),
            patch.object(torch.jit, "load", return_value=model),
            patch.object(
                model_loader.BACKEND, "move_model", return_value=compiled_model
            ) as move,
        ):
            self.assertIs(model_loader.load_model(self.pt_info), model)
            self.compile.assert_not_called()
            move.assert_not_called()
            self.assertIs(
                model_loader.load_model(
                    self.pt_info, acceleration=True, device_map="cuda:0"
                ),
                compiled_model,
            )
        self.compile.assert_called_once_with(model)
        move.assert_called_once_with(compiled_model, "cuda:0")
        self.install.assert_not_called()

    def test_explicit_fp32_replaces_legacy_pt_acceleration(self):
        model = torch.nn.Linear(1, 1)
        with (
            patch.dict(os.environ, {"AINODE_FP32_EXECUTION": "compile"}),
            patch.object(model_loader.os.path, "exists", return_value=True),
            patch.object(torch.jit, "load", return_value=model),
            patch.object(
                model_loader.BACKEND, "move_model", return_value=model
            ) as move,
        ):
            result = model_loader.load_model(
                self.pt_info, acceleration=True, device_map="cuda:0"
            )
        self.assertIs(result, model)
        self.compile.assert_not_called()
        move.assert_called_once_with(model, "cuda:0")
        self.install.assert_called_once()
        self.assertIs(self.install.call_args.args[0], model)

    def test_transformers_load_uses_fp32_only_with_explicit_opt_in(self):
        model = torch.nn.Linear(1, 1)
        model_info = SimpleNamespace(model_id="hf-model", model_type="hf", auto_map={})
        with patch.object(model_loader, "load_transformers_model", return_value=model):
            self.assertIs(model_loader.load_model(model_info, acceleration=True), model)
            self.install.assert_not_called()
            with patch.dict(os.environ, {"AINODE_FP32_EXECUTION": "compile"}):
                self.assertIs(model_loader.load_model(model_info), model)
        self.compile.assert_not_called()
        self.install.assert_called_once()
        self.assertIs(self.install.call_args.args[0], model)

    def test_hub_mixin_load_moves_once_and_uses_explicit_fp32(self):
        model = torch.nn.Linear(1, 1)
        info = SimpleNamespace(
            model_id="toto",
            model_type="toto",
            auto_map=None,
            hub_mixin_cls="modeling_toto.Toto",
        )
        model_class = SimpleNamespace(from_pretrained=lambda path: model)
        with (
            patch.dict(os.environ, {"AINODE_FP32_EXECUTION": "compile"}),
            patch.object(
                model_loader,
                "get_model_and_config_by_native_code",
                return_value=(model_class, None),
            ),
            patch.object(
                model_loader.BACKEND, "move_model", return_value=model
            ) as move,
        ):
            self.assertIs(model_loader.load_model(info, device_map="cuda:0"), model)
        move.assert_called_once_with(model, "cuda:0")
        self.install.assert_called_once()
        self.assertIs(self.install.call_args.args[0], model)

    def test_removed_candidates_are_rejected_even_alongside_compile(self):
        with patch.object(model_loader, "_load_torchscript_model") as load_pt:
            for candidate in ("graph", "buckets", "autotune"):
                with (
                    self.subTest(candidate=candidate),
                    patch.dict(
                        os.environ, {"AINODE_FP32_EXECUTION": f"compile,{candidate}"}
                    ),
                ):
                    with self.assertRaisesRegex(ValueError, candidate):
                        model_loader.load_model(self.pt_info)
        load_pt.assert_not_called()
