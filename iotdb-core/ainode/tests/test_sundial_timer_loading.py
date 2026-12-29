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

import tempfile
import unittest

import torch

from iotdb.ainode.core.model.sundial.configuration_sundial import SundialConfig
from iotdb.ainode.core.model.sundial.modeling_sundial import SundialForPrediction
from iotdb.ainode.core.model.timer_xl.configuration_timer import TimerConfig
from iotdb.ainode.core.model.timer_xl.modeling_timer import TimerForPrediction


class ForecastCheckpointTest(unittest.TestCase):
    def test_sundial(self):
        self.check_round_trip(
            SundialForPrediction, SundialConfig, num_sampling_steps=3, flow_loss_depth=1
        )

    def test_timer_xl(self):
        self.check_round_trip(TimerForPrediction, TimerConfig)

    @torch.no_grad()
    def check_round_trip(self, model_cls, config_cls, **kwargs):
        config = config_cls(
            input_token_len=4,
            output_token_lens=[8],
            hidden_size=16,
            intermediate_size=24,
            num_hidden_layers=2,
            num_attention_heads=2,
            max_position_embeddings=24,
            **kwargs,
        )
        with tempfile.TemporaryDirectory() as path, torch.random.fork_rng(devices=[]):
            torch.manual_seed(17)
            model = model_cls(config).eval()
            # A zero bias would hide accidental reinitialization on load.
            for name, parameter in model.named_parameters():
                if name.endswith(".bias"):
                    parameter.fill_(0.25)
            model.save_pretrained(path)
            loaded = model_cls.from_pretrained(path, local_files_only=True).eval()

            with self.subTest("checkpoint"):
                torch.testing.assert_close(
                    loaded.state_dict(), model.state_dict(), atol=0, rtol=0
                )
            with self.subTest("rotary buffers"):
                torch.testing.assert_close(
                    dict(loaded.named_buffers()),
                    dict(model.named_buffers()),
                    atol=0,
                    rtol=0,
                )
            with self.subTest("forecast"):
                series = torch.linspace(-1, 1, 16).reshape(1, -1)
                # Sundial samples its forecast, so replay the same random draws.
                torch.manual_seed(75)
                expected = model(input_ids=series).logits
                torch.manual_seed(75)
                actual = loaded(input_ids=series).logits
                torch.testing.assert_close(actual, expected)
