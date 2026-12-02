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


import unittest

import numpy as np

from iotdb.tsfile.utils.tsblock_serde import repeat


class RleExpansionTest(unittest.TestCase):
    def test_numeric_scalar_expansion_preserves_exact_encoded_bits(self):
        for dtype in (">i4", "<i4", ">i8", "<i8", ">f4", "<f4", ">f8", "<f8"):
            for value in (0, 1, -1):
                column = np.array([value], dtype=dtype)
                for count in (0, 1, 96, 512, 8192):
                    expanded = repeat(column, 2, count)
                    self.assertEqual(expanded.shape, (count,))
                    self.assertEqual(
                        expanded.astype(dtype, copy=False).tobytes(),
                        column.tobytes() * count,
                    )
        for bits in (0x80000000, 0x7FC00001, 0x7F800000, 0xFF800000):
            encoded = bits.to_bytes(4, "big")
            column = np.frombuffer(encoded, dtype=">f4")
            expanded = repeat(column, 3, 512)
            self.assertEqual(
                expanded.astype(">f4", copy=False).tobytes(), encoded * 512
            )

    def test_boolean_text_and_empty_inputs_keep_existing_behavior(self):
        for kind, value in [
            (0, np.array([True])),
            (5, np.array([b"abc"], dtype=object)),
        ]:
            actual = repeat(value, kind, 4)
            self.assertEqual(actual.tolist(), [value[0]] * 4)
        self.assertEqual(repeat(np.array([], dtype=">i8"), 2, 512).size, 0)


if __name__ == "__main__":
    unittest.main()
