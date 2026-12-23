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

from iotdb.ainode.core.model.chronos2.config import Chronos2CoreConfig
from iotdb.ainode.core.model.chronos2.model import Chronos2Model

QUANTILES = [0.1, 0.5, 0.9]


def _tiny_model():
    return Chronos2Model(
        Chronos2CoreConfig(
            d_model=32,
            d_kv=16,
            d_ff=64,
            num_layers=2,
            num_heads=2,
            dropout_rate=0.0,
            chronos_config={
                "context_length": 64,
                "output_patch_size": 8,
                "input_patch_size": 8,
                "input_patch_stride": 8,
                "quantiles": QUANTILES,
                "use_reg_token": True,
                "use_arcsinh": True,
                "max_output_patches": 2,
                "time_encoding_scale": 64,
            },
        )
    ).eval()


class Chronos2LoadTest(unittest.TestCase):
    """from_pretrained returns the model that was saved."""

    @classmethod
    def setUpClass(cls):
        torch.manual_seed(0)
        cls.saved = _tiny_model()
        with tempfile.TemporaryDirectory() as path:
            cls.saved.save_pretrained(path)
            cls.loaded = Chronos2Model.from_pretrained(path).eval()

    def test_loaded_weights_match_the_checkpoint(self):
        loaded = self.loaded.state_dict()
        self.assertEqual(loaded.keys(), self.saved.state_dict().keys())
        for name, tensor in self.saved.state_dict().items():
            with self.subTest(name=name):
                self.assertTrue(torch.equal(loaded[name], tensor))

    def test_buffers_missing_from_the_checkpoint_are_restored(self):
        saved = dict(self.saved.named_buffers())
        loaded = dict(self.loaded.named_buffers())
        self.assertEqual(loaded.keys(), saved.keys())
        self.assertIn("quantiles", loaded)
        self.assertTrue(any(name.endswith("inv_freq") for name in loaded))
        for name, tensor in saved.items():
            with self.subTest(name=name):
                self.assertNotIn(name, self.saved.state_dict())
                self.assertTrue(torch.equal(loaded[name], tensor))
        torch.testing.assert_close(loaded["quantiles"], torch.tensor(QUANTILES))

    def test_loaded_model_forecasts_like_the_saved_one(self):
        context = torch.sin(torch.arange(64) / 5).unsqueeze(0)
        with torch.no_grad():
            expected = self.saved(context, num_output_patches=2).quantile_preds
            actual = self.loaded(context, num_output_patches=2).quantile_preds
        self.assertEqual(expected.shape, (1, len(QUANTILES), 16))
        self.assertTrue(torch.isfinite(expected).all())
        torch.testing.assert_close(actual, expected)

    def test_new_model_is_initialised(self):
        # The weights of a model that is not loaded are still drawn at random
        weight = self.saved.encoder.block[0].layer[0].self_attention.q.weight
        std = self.saved.config.initializer_factor * (32 * 16) ** -0.5
        self.assertAlmostEqual(weight.std().item(), std, delta=std / 4)


if __name__ == "__main__":
    unittest.main()
