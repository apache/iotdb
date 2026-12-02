# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

import threading
import time
import unittest
from types import SimpleNamespace

from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport

from iotdb.ainode.core.rpc.service import AINodeThreadPoolServer
from iotdb.thrift.ainode import IAINodeRPCService
from iotdb.thrift.ainode.ttypes import TShowAIDevicesResp
from iotdb.thrift.common.ttypes import TSStatus


class RPCConnectionsTest(unittest.TestCase):
    def setUp(self):
        handler = SimpleNamespace(
            showAIDevices=lambda: TShowAIDevicesResp(
                status=TSStatus(code=200), deviceIdMap={"cpu": "cpu"}
            )
        )
        transport = TSocket.TServerSocket(host="127.0.0.1", port=0)
        self.server = AINodeThreadPoolServer(
            IAINodeRPCService.Processor(handler),
            transport,
            TTransport.TFramedTransportFactory(),
            TBinaryProtocol.TBinaryProtocolFactory(),
            daemon=True,
            max_clients=16,
        )
        self.thread = threading.Thread(target=self.server.serve, daemon=True)
        self.thread.start()
        deadline = time.monotonic() + 5
        while transport.handle is None:
            if time.monotonic() >= deadline:
                self.fail("RPC listener did not start")
            time.sleep(0.01)
        self.port = transport.handle.getsockname()[1]
        self.transports = []

    def connect(self):
        socket = TSocket.TSocket("127.0.0.1", self.port)
        socket.setTimeout(1000)
        transport = TTransport.TFramedTransport(socket)
        transport.open()
        self.transports.append(transport)
        return IAINodeRPCService.Client(TBinaryProtocol.TBinaryProtocol(transport))

    def tearDown(self):
        for transport in self.transports:
            transport.close()
        self.server.stop()
        self.thread.join(timeout=2)
        self.assertFalse(self.thread.is_alive())

    def test_idle_connections_do_not_starve_new_rpc(self):
        # Old TThreadPoolServer stalls once its ten workers own these sockets.
        for _ in range(12):
            self.assertEqual(self.connect().showAIDevices().status.code, 200)
        self.assertEqual(self.connect().showAIDevices().deviceIdMap, {"cpu": "cpu"})

    def test_limit_rejects_promptly_and_released_slot_is_reusable(self):
        for _ in range(16):
            self.assertEqual(self.connect().showAIDevices().status.code, 200)
        with self.assertRaises(TTransport.TTransportException):
            self.connect().showAIDevices()
        self.transports[0].close()
        deadline = time.monotonic() + 2
        while len(self.server._clients) == 16 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(self.connect().showAIDevices().status.code, 200)

    def test_nonpositive_connection_limit_is_invalid(self):
        with self.assertRaises(ValueError):
            AINodeThreadPoolServer(None, None, max_clients=0)


if __name__ == "__main__":
    unittest.main()
