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

import io
import unittest
from unittest import mock

import torch
from torch.nn.utils.rnn import (
    PackedSequence,
    pack_padded_sequence,
    pad_packed_sequence,
    unpack_sequence,
)
from transformers import PretrainedConfig, PreTrainedModel


def bare_list_annotation():
    values: list = []
    return values


def bare_tuple_annotation():
    values: tuple = ()
    return values


class DependencySecurityTest(unittest.TestCase):
    def test_frozen_builtin_transformers_model_skips_experts_source_probe(self):
        from iotdb.ainode.core.model import model_loader
        from iotdb.ainode.core.model.model_constants import ModelCategory, ModelStates
        from iotdb.ainode.core.model.model_info import ModelInfo

        class TinyModel(PreTrainedModel):
            @classmethod
            def from_pretrained(cls, model_path, config, **kwargs):
                return cls(config)

            def __init__(self, config):
                super().__init__(config)

            def forward(self, input_ids):
                return input_ids

        model_info = ModelInfo(
            model_id="tiny",
            category=ModelCategory.BUILTIN,
            state=ModelStates.ACTIVE,
            auto_map={"AutoConfig": "config.Config", "AutoModel": "model.Model"},
        )
        config = PretrainedConfig()

        with (
            mock.patch.object(
                model_loader,
                "get_model_and_config_by_native_code",
                return_value=(TinyModel, config),
            ),
            mock.patch.object(model_loader, "get_model_path", return_value="unused"),
            mock.patch.object(
                model_loader.BACKEND,
                "move_model",
                side_effect=lambda model, device: model,
            ),
            mock.patch.object(
                PreTrainedModel,
                "_can_set_experts_implementation",
                side_effect=AssertionError("frozen model source must not be read"),
            ),
        ):
            model = model_loader.load_transformers_model(model_info)

        self.assertIsInstance(model, TinyModel)
        self.assertEqual("eager", config._experts_implementation)

    def test_custom_pretrained_model_bases_skip_experts_source_probe(self):
        from iotdb.ainode.core.model.moirai2.configuration_moirai2 import Moirai2Config
        from iotdb.ainode.core.model.moirai2.modeling_moirai2 import (
            Moirai2PreTrainedModel,
        )
        from iotdb.ainode.core.model.moment.configuration_moment import MomentConfig
        from iotdb.ainode.core.model.moment.modeling_moment import MomentPreTrainedModel

        for config_class, model_class in (
            (MomentConfig, MomentPreTrainedModel),
            (Moirai2Config, Moirai2PreTrainedModel),
        ):
            with self.subTest(model=model_class.__name__):
                config = config_class()
                with mock.patch.object(
                    PreTrainedModel,
                    "_can_set_experts_implementation",
                    side_effect=AssertionError("frozen model source must not be read"),
                ):
                    model = model_class(config)

                self.assertIs(model.config, config)
                self.assertEqual("eager", config._experts_implementation)
                self.assertEqual("eager", config._experts_implementation_internal)

    def test_toto_model_skips_experts_source_probe(self):
        from iotdb.ainode.core.model.toto.configuration_toto import TotoConfig
        from iotdb.ainode.core.model.toto.modeling_toto import TotoPreTrainedModel

        config = TotoConfig()
        with mock.patch.object(
            PreTrainedModel,
            "_can_set_experts_implementation",
            side_effect=AssertionError("frozen model source must not be read"),
        ):
            model = TotoPreTrainedModel(config)

        self.assertIs(model.config, config)
        self.assertEqual("eager", config._experts_implementation)
        self.assertEqual("eager", config._experts_implementation_internal)

    def test_sundial_generation_uses_patch_position_ids(self):
        from iotdb.ainode.core.model.sundial.configuration_sundial import SundialConfig
        from iotdb.ainode.core.model.sundial.modeling_sundial import (
            SundialForPrediction,
        )

        config = SundialConfig(
            input_token_len=16,
            hidden_size=16,
            intermediate_size=32,
            output_token_lens=[16],
            num_hidden_layers=1,
            num_attention_heads=2,
            flow_loss_depth=1,
            num_sampling_steps=1,
            diffusion_batch_mul=1,
        )
        model = SundialForPrediction(config).eval()
        inputs = torch.linspace(-1, 1, 64).reshape(1, -1)

        with torch.no_grad():
            predictions = model.generate(
                inputs=inputs, max_new_tokens=32, revin=False, num_samples=1
            )

        self.assertEqual((1, 1, 32), tuple(predictions.shape))

    def test_timer_generation_uses_patch_position_ids(self):
        from iotdb.ainode.core.model.timer_xl.configuration_timer import TimerConfig
        from iotdb.ainode.core.model.timer_xl.modeling_timer import TimerForPrediction

        config = TimerConfig(
            input_token_len=4,
            hidden_size=16,
            intermediate_size=32,
            output_token_lens=[4],
            num_hidden_layers=1,
            num_attention_heads=2,
            max_position_embeddings=16,
        )
        model = TimerForPrediction(config).eval()
        input_ids = torch.arange(24, dtype=torch.float).reshape(1, -1)
        attention_mask = torch.ones((1, 6), dtype=torch.long)
        raw_sample_position_ids = torch.tensor([[0, 1, 106, 107, 108, 109]])

        model_inputs = model.prepare_inputs_for_generation(
            input_ids,
            attention_mask=attention_mask,
            position_ids=raw_sample_position_ids,
        )

        self.assertTrue(
            torch.equal(torch.arange(6).reshape(1, -1), model_inputs["position_ids"])
        )
        with torch.no_grad():
            outputs = model(**model_inputs, max_output_length=4)
        self.assertEqual((1, 4), tuple(outputs.logits.shape))

        past_key_values = ((torch.zeros((1, 1, 4, 8)), torch.zeros((1, 1, 4, 8))),)
        cached_model_inputs = model.prepare_inputs_for_generation(
            input_ids,
            past_key_values=past_key_values,
            attention_mask=attention_mask,
            position_ids=raw_sample_position_ids,
        )

        self.assertTrue(
            torch.equal(torch.tensor([[4, 5]]), cached_model_inputs["position_ids"])
        )
        self.assertTrue(
            torch.equal(input_ids[:, -8:], cached_model_inputs["input_ids"])
        )

    def test_empty_packed_sequences_are_rejected(self):
        # CVE-2025-2998 / CVE-2025-2999: reject empty batch_sizes before
        # _pad_packed_sequence reads its first element.
        packed = PackedSequence(torch.empty(0, 5), torch.empty(0, dtype=torch.int64))
        for unpack in (pad_packed_sequence, unpack_sequence):
            with self.subTest(unpack=unpack.__name__):
                with self.assertRaisesRegex(
                    RuntimeError, "batch_sizes can not be empty"
                ):
                    unpack(packed)

    def test_valid_packed_sequences_round_trip(self):
        values = torch.arange(24, dtype=torch.float32).reshape(2, 3, 4)
        lengths = torch.tensor([3, 2])
        packed = pack_padded_sequence(values, lengths, batch_first=True)
        padded, actual_lengths = pad_packed_sequence(packed, batch_first=True)
        torch.testing.assert_close(actual_lengths, lengths)
        torch.testing.assert_close(padded[0], values[0])
        torch.testing.assert_close(padded[1, :2], values[1, :2])
        sequences = unpack_sequence(packed)
        self.assertEqual(2, len(sequences))
        torch.testing.assert_close(sequences[0], values[0])
        torch.testing.assert_close(sequences[1], values[1, :2])

    def test_lstm_rejects_inconsistent_gate_weights(self):
        # CVE-2025-3001: all four LSTM gates must have hidden_size rows.
        inputs = torch.zeros(2, 3)
        hidden = (torch.zeros(2, 4), torch.zeros(2, 4))
        weight_ih = torch.zeros(16, 3)
        weight_hh = torch.zeros(16, 4)
        for name, actual_ih, actual_hh in (
            ("weight_ih", torch.zeros(17, 3), weight_hh),
            ("weight_hh", weight_ih, torch.zeros(17, 4)),
        ):
            with self.subTest(weight=name):
                with self.assertRaisesRegex(RuntimeError, name):
                    torch.lstm_cell(inputs, hidden, actual_ih, actual_hh)
        output_hidden, output_cell = torch.lstm_cell(
            inputs, hidden, weight_ih, weight_hh
        )
        torch.testing.assert_close(output_hidden, hidden[0])
        torch.testing.assert_close(output_cell, hidden[1])

    def test_jit_rejects_bare_container_annotations(self):
        # CVE-2025-3000: reject bare container value annotations at compile time.
        for container, function in (
            ("list", bare_list_annotation),
            ("tuple", bare_tuple_annotation),
        ):
            with self.subTest(container=container):
                with self.assertRaisesRegex(
                    RuntimeError,
                    f"Attempted to use {container} without a contained type",
                ):
                    torch.jit.script(function)

    def test_torchscript_model_save_load_preserves_inference(self):
        # AINode loads TorchScript models with torch.jit.load. Exercise the
        # real serialization and inference path without downloading a model.
        model = torch.nn.Linear(3, 2).eval()
        with torch.no_grad():
            model.weight.copy_(torch.arange(6, dtype=torch.float32).reshape(2, 3))
            model.bias.copy_(torch.tensor([1.0, -1.0]))
        inputs = torch.tensor([[1.0, 2.0, 3.0], [3.0, 2.0, 1.0]])
        buffer = io.BytesIO()
        torch.jit.save(torch.jit.script(model), buffer)
        buffer.seek(0)
        restored = torch.jit.load(buffer, map_location="cpu")
        with torch.no_grad():
            torch.testing.assert_close(restored(inputs), model(inputs))


if __name__ == "__main__":
    unittest.main()
