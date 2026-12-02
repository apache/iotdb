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
import socket
import threading

from thrift.protocol import TBinaryProtocol, TCompactProtocol
from thrift.server import TServer
from thrift.transport import TSocket, TSSLSocket

from iotdb.ainode.core.config import AINodeDescriptor
from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.rpc.framed_transport import BoundedFramedTransportFactory
from iotdb.ainode.core.rpc.handler import AINodeRPCServiceHandler
from iotdb.thrift.ainode import IAINodeRPCService

logger = Logger()


class AINodeThreadPoolServer(TServer.TThreadedServer):
    def __init__(self, *args, **kwargs):
        max_clients = kwargs.pop("max_clients", 256)
        if max_clients < 1:
            raise ValueError("max_clients must be positive")
        super().__init__(*args, **kwargs)
        self._client_slots = threading.BoundedSemaphore(max_clients)
        self._clients = set()
        self._clients_lock = threading.Lock()
        self._stop_event = threading.Event()

    def serve(self) -> None:
        logger.info("The RPC service thread pool of IoTDB-AINode begins to serve...")
        # Pump the socket for clients and spawn a dedicated thread per connection so
        # persistent pooled clients from DataNode/ConfigNode cannot starve concurrent RPCs.
        with self._clients_lock:
            if self._stop_event.is_set():
                return
            self.serverTransport.listen()
            handle = getattr(self.serverTransport, "handle", None)
            if handle is not None and hasattr(handle, "settimeout"):
                # set handle timeout to 100ms
                handle.settimeout(0.1)
        while not self._stop_event.is_set():
            try:
                client = self.serverTransport.accept()
                if not client:
                    continue
                with self._clients_lock:
                    if self._stop_event.is_set():
                        client.close()
                        break
                    if not self._client_slots.acquire(blocking=False):
                        client.close()
                        logger.warning("AINode RPC connection limit reached")
                        continue
                    self._clients.add(client)
                try:
                    threading.Thread(
                        target=self._serve_client, args=(client,), daemon=self.daemon
                    ).start()
                except Exception:
                    self._release_client(client)
                    raise
            except socket.timeout:
                continue
            except Exception as x:
                if self._stop_event.is_set():
                    break
                logger.error(x)
        logger.info(
            "The RPC service thread pool of IoTDB-AINode has successfully stopped."
        )

    def _release_client(self, client):
        try:
            client.close()
        finally:
            with self._clients_lock:
                self._clients.discard(client)
            self._client_slots.release()

    def _serve_client(self, client):
        try:
            self.handle(client)
        finally:
            self._release_client(client)

    def stop(self) -> None:
        with self._clients_lock:
            if self._stop_event.is_set():
                return
            logger.info("Stopping the RPC service thread pool of IoTDB-AINode...")
            self._stop_event.set()
            self.serverTransport.close()
            for client in self._clients:
                handle = getattr(client, "handle", None)
                if handle is not None:
                    try:
                        handle.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass


class AINodeRPCService(threading.Thread):
    def __init__(self, handler: AINodeRPCServiceHandler):
        super().__init__()
        self.exit_code = 0
        self._stop_event = threading.Event()
        self._handler = handler
        frontends = int(os.environ.get("AINODE_FRONTEND_PROCESSES", "0"))
        if frontends:
            from iotdb.ainode.core.rpc.process_frontend import ProcessFrontendServer

            self.__pool_server = ProcessFrontendServer(handler, frontends)
            return
        processor = IAINodeRPCService.Processor(handler=self._handler)
        if AINodeDescriptor().get_config().get_ain_internal_ssl_enabled():
            import ssl
            import sys

            if sys.version_info >= (3, 10):
                context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            else:
                context = ssl.SSLContext(ssl.PROTOCOL_TLS)
                context.verify_mode = ssl.CERT_REQUIRED
            context.check_hostname = False
            context.load_verify_locations(
                cafile=AINodeDescriptor().get_config().get_ain_thrift_ssl_cert_file()
            )
            context.load_cert_chain(
                certfile=AINodeDescriptor().get_config().get_ain_thrift_ssl_cert_file(),
                keyfile=AINodeDescriptor().get_config().get_ain_thrift_ssl_key_file(),
            )
            transport = TSSLSocket.TSSLServerSocket(
                host=AINodeDescriptor().get_config().get_ain_rpc_address(),
                port=AINodeDescriptor().get_config().get_ain_rpc_port(),
                ssl_context=context,
            )
        else:
            transport = TSocket.TServerSocket(
                host=AINodeDescriptor().get_config().get_ain_rpc_address(),
                port=AINodeDescriptor().get_config().get_ain_rpc_port(),
            )
        max_frame_size = AINodeDescriptor().get_config().get_ain_rpc_max_frame_size()
        transport_factory = BoundedFramedTransportFactory(max_frame_size)
        logger.info("AINode RPC receive frame limit: {} bytes".format(max_frame_size))
        if AINodeDescriptor().get_config().get_ain_thrift_compression_enabled():
            protocol_factory = TCompactProtocol.TCompactProtocolFactory(
                string_length_limit=max_frame_size
            )
        else:
            protocol_factory = TBinaryProtocol.TBinaryProtocolFactory(
                string_length_limit=max_frame_size
            )
        # Create daemon thread pool server
        self.__pool_server = AINodeThreadPoolServer(
            processor,
            transport,
            transport_factory,
            protocol_factory,
            daemon=True,
            max_clients=AINodeDescriptor()
            .get_config()
            .get_ain_rpc_max_concurrent_client_num(),
        )

    def serve_inherited(self, listener, slots):
        # Both plain and TLS transports retain their normal accept/protocol path.
        self.__pool_server.serverTransport.handle = listener
        self.__pool_server.serverTransport.listen = lambda: None
        self.__pool_server._client_slots = slots
        self.run()

    def run(self) -> None:
        logger.info("The RPC service of IoTDB-AINode begins to run...")
        try:
            self.__pool_server.serve()
        except Exception as e:
            self.exit_code = 1
            logger.error(e)
        finally:
            logger.info("The RPC service of IoTDB-AINode exited.")

    def stop(self) -> None:
        if not self._stop_event.is_set():
            logger.info("Stopping the RPC service of IoTDB-AINode...")
            self._stop_event.set()
            getattr(self._handler, "begin_stop", lambda: None)()
            self.__pool_server.stop()
            self._handler.stop()
