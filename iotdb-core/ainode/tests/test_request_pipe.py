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
import sys
import unittest
from unittest.mock import MagicMock, patch

from iotdb.ainode.core.inference.pool_controller import configure_request_pipe


class RequestPipeTest(unittest.TestCase):
    @patch.dict(os.environ, {"AINODE_REQUEST_PIPE_BYTES": "0"})
    def test_default_does_not_change_queue(self):
        queue = MagicMock()
        self.assertIsNone(configure_request_pipe(queue))
        queue._writer.fileno.assert_not_called()

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux pipe capacity")
    @patch.dict(os.environ, {"AINODE_REQUEST_PIPE_BYTES": "524288"})
    def test_capacity_is_applied_to_own_pipe(self):
        import fcntl
        import multiprocessing

        queue = multiprocessing.get_context("spawn").Queue()
        try:
            actual = configure_request_pipe(queue)
            if actual is None:
                self.skipTest("Pipe resizing is not permitted by this platform")
            self.assertGreaterEqual(actual, 524288)
            self.assertEqual(
                fcntl.fcntl(queue._reader.fileno(), fcntl.F_GETPIPE_SZ), actual
            )
        finally:
            queue.close()
            queue.join_thread()

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux pipe capacity")
    @patch.dict(os.environ, {"AINODE_REQUEST_PIPE_BYTES": "524288"})
    def test_denied_resize_keeps_platform_queue(self):
        with patch("fcntl.fcntl", side_effect=PermissionError("denied")):
            self.assertIsNone(configure_request_pipe(MagicMock()))

    @patch.dict(os.environ, {"AINODE_REQUEST_PIPE_BYTES": "2097152"})
    def test_unbounded_pipe_setting_is_rejected(self):
        with self.assertRaises(ValueError):
            configure_request_pipe(MagicMock())


if __name__ == "__main__":
    unittest.main()
