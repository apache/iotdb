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
import threading
import time
import unittest
from struct import pack
from types import SimpleNamespace
from unittest.mock import patch

from thrift.protocol import TBinaryProtocol, TCompactProtocol
from thrift.transport import TSocket, TTransport

from iotdb.ainode.core.config import AINodeConfig, AINodeDescriptor
from iotdb.ainode.core.constant import AINODE_CONF_FILE_NAME
from iotdb.ainode.core.rpc.framed_transport import (
    BoundedFramedTransport,
    BoundedFramedTransportFactory,
)
from iotdb.ainode.core.rpc.service import AINodeThreadPoolServer
from iotdb.thrift.ainode import IAINodeRPCService
from iotdb.thrift.ainode.ttypes import TInferenceReq, TInferenceResp
from iotdb.thrift.common.ttypes import TSStatus


class FrameLimitsTest(unittest.TestCase):
    def test_rejects_size_before_reading_payload(self):
        for declared_size, error_type in (
            (-1, TTransport.TTransportException.NEGATIVE_SIZE),
            (129, TTransport.TTransportException.SIZE_LIMIT),
        ):
            source = TTransport.TMemoryBuffer(pack("!i", declared_size) + b"untouched")
            transport = BoundedFramedTransport(source, 128)
            with self.assertRaises(TTransport.TTransportException) as raised:
                transport.read(1)
            self.assertEqual(raised.exception.type, error_type)
            self.assertEqual(source.read(9), b"untouched")

    def test_exact_boundary_and_fast_reader_across_frames(self):
        source = TTransport.TMemoryBuffer(
            pack("!i", 3) + b"abc" + pack("!i", 3) + b"def"
        )
        transport = BoundedFramedTransportFactory(3).getTransport(source)
        self.assertEqual(transport.read(2), b"ab")
        self.assertEqual(
            transport.cstringio_refill(transport.cstringio_buf.read(), 4).read(),
            b"cdef",
        )

    def test_empty_frame_and_standard_writer_remain_compatible(self):
        source = TTransport.TMemoryBuffer(pack("!i", 0) + pack("!i", 1) + b"x")
        transport = BoundedFramedTransport(source, 1)
        self.assertEqual(transport.read(1), b"")
        self.assertEqual(transport.read(1), b"x")
        output = TTransport.TMemoryBuffer()
        writer = BoundedFramedTransport(output, 1)
        writer.write(b"payload")
        writer.flush()
        self.assertEqual(output.getvalue(), pack("!i", 7) + b"payload")

    def test_config_defaults_and_invalid_values(self):
        config = AINodeConfig()
        self.assertEqual(config.get_ain_rpc_max_frame_size(), 16384000)
        self.assertEqual(config.get_ain_config_node_max_frame_size(), 16384000)
        self.assertEqual(config.get_ain_inference_max_output_length(), 2880)
        for invalid in (0, -1, 0x40000000):
            with self.subTest(value=invalid):
                for setter in (
                    config.set_ain_rpc_max_frame_size,
                    config.set_ain_config_node_max_frame_size,
                    BoundedFramedTransportFactory,
                ):
                    with self.assertRaises(ValueError):
                        setter(invalid)
        for invalid in (0, -1):
            with self.assertRaises(ValueError):
                config.set_ain_inference_max_output_length(invalid)

    def load_config(self, properties):
        descriptor = AINodeDescriptor()
        config = AINodeConfig()
        module = "iotdb.ainode.core.config"
        with patch.object(descriptor, "_config", config), patch(
            module + ".os.path.exists",
            side_effect=lambda value: os.fspath(value).endswith(AINODE_CONF_FILE_NAME),
        ), patch(module + ".load_properties", return_value=properties):
            descriptor._load_config_from_file()
        return config

    def test_limits_are_loaded_from_properties(self):
        config = self.load_config(
            {
                "ain_rpc_max_frame_size": "33554432",
                "ain_config_node_max_frame_size": "1048576",
                "ain_inference_max_output_length": "8192",
            }
        )
        self.assertEqual(config.get_ain_rpc_max_frame_size(), 33554432)
        self.assertEqual(config.get_ain_config_node_max_frame_size(), 1048576)
        self.assertEqual(config.get_ain_inference_max_output_length(), 8192)

    def test_invalid_file_limits_fail_startup(self):
        for key in (
            "ain_rpc_max_frame_size",
            "ain_config_node_max_frame_size",
            "ain_inference_max_output_length",
        ):
            for value in ("0", "-1", "not-an-integer"):
                with self.subTest(key=key, value=value):
                    with self.assertRaises(ValueError):
                        self.load_config({key: value})

    def test_real_rpc_above_old_limit_with_both_protocols(self):
        payload = b"x" * 16384001
        for protocol_type, factory_type in (
            (TBinaryProtocol.TBinaryProtocol, TBinaryProtocol.TBinaryProtocolFactory),
            (
                TCompactProtocol.TCompactProtocol,
                TCompactProtocol.TCompactProtocolFactory,
            ),
        ):
            with self.subTest(protocol=protocol_type.__name__):
                seen = []

                def inference(request):
                    seen.append((request.modelId, len(request.dataset)))
                    return TInferenceResp(
                        status=TSStatus(code=200),
                        inferenceResult=[request.dataset],
                    )

                listener = TSocket.TServerSocket(host="127.0.0.1", port=0)
                server = AINodeThreadPoolServer(
                    IAINodeRPCService.Processor(SimpleNamespace(inference=inference)),
                    listener,
                    BoundedFramedTransportFactory(32 * 1024 * 1024),
                    factory_type(),
                    daemon=True,
                    max_clients=2,
                )
                thread = threading.Thread(target=server.serve, daemon=True)
                thread.start()
                transport = None
                try:
                    deadline = time.monotonic() + 5
                    while listener.handle is None and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertIsNotNone(listener.handle)
                    socket = TSocket.TSocket(
                        "127.0.0.1", listener.handle.getsockname()[1]
                    )
                    socket.setTimeout(5000)
                    transport = BoundedFramedTransport(socket, 32 * 1024 * 1024)
                    transport.open()
                    client = IAINodeRPCService.Client(protocol_type(transport))
                    result = client.inference(
                        TInferenceReq(modelId="frame-test", dataset=payload)
                    )
                    self.assertEqual(result.status.code, 200)
                    self.assertEqual(result.inferenceResult, [payload])
                    self.assertEqual(seen, [("frame-test", len(payload))])
                finally:
                    if transport is not None:
                        transport.close()
                    server.stop()
                    thread.join(timeout=3)
                    self.assertFalse(thread.is_alive())


if __name__ == "__main__":
    unittest.main()
