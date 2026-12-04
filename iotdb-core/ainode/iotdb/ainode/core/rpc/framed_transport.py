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
from io import BytesIO
from struct import unpack

from thrift.transport import TTransport


class BoundedFramedTransport(TTransport.TFramedTransport):
    def __init__(self, transport, max_frame_size):
        if not 0 < max_frame_size <= 0x3FFFFFFF:
            raise ValueError("max_frame_size must be between 1 and 1073741823")
        super().__init__(transport)
        self._transport = transport
        self._max_frame_size = max_frame_size
        self._read_buffer = BytesIO()

    def read(self, size):
        value = self._read_buffer.read(size)
        if value:
            return value
        self.readFrame()
        return self._read_buffer.read(size)

    def readFrame(self):
        size = unpack("!i", self._transport.readAll(4))[0]
        if size < 0:
            raise TTransport.TTransportException(
                TTransport.TTransportException.NEGATIVE_SIZE,
                "Read a negative frame size ({})".format(size),
            )
        if size > self._max_frame_size:
            raise TTransport.TTransportException(
                TTransport.TTransportException.SIZE_LIMIT,
                "Frame size ({}) larger than the maximum ({})".format(
                    size, self._max_frame_size
                ),
            )
        self._read_buffer = BytesIO(self._transport.readAll(size))

    @property
    def cstringio_buf(self):
        return self._read_buffer

    def cstringio_refill(self, prefix, required_length):
        while len(prefix) < required_length:
            self.readFrame()
            prefix += self._read_buffer.getvalue()
        self._read_buffer = BytesIO(prefix)
        return self._read_buffer


class BoundedFramedTransportFactory(TTransport.TTransportFactoryBase):
    def __init__(self, max_frame_size):
        if not 0 < max_frame_size <= 0x3FFFFFFF:
            raise ValueError("max_frame_size must be between 1 and 1073741823")
        self.max_frame_size = max_frame_size

    def getTransport(self, transport):
        return BoundedFramedTransport(transport, self.max_frame_size)
