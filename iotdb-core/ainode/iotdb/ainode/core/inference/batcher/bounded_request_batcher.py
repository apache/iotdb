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

import queue
from collections import deque


class BoundedRequestBatcher:
    """Wait for work, then drain FIFO within request and input-point budgets.

    The first request is always admitted. A request larger than the budget is
    evaluated alone instead of starving indefinitely. Overflow stays first for
    the next batch; empty queues do not impose a fixed polling delay.
    """

    def __init__(
        self, waiting_queue, stop_event, max_requests=32, max_input_points=65536
    ):
        if max_requests < 1 or max_input_points < 1:
            raise ValueError("Batch limits must be positive")
        self.waiting_queue = waiting_queue
        self.stop_event = stop_event
        self.max_requests = max_requests
        self.max_input_points = max_input_points
        self.pending = None
        self.continuations = deque()
        self._prefer_continuation = False

    def requeue(self, request):
        self.continuations.append(request)

    def _take(self, block=False):
        if self.continuations and self._prefer_continuation:
            self._prefer_continuation = False
            return self.continuations.popleft()
        try:
            request = (
                self.waiting_queue.get(timeout=0.1)
                if block and not self.continuations
                else self.waiting_queue.get_nowait()
            )
        except queue.Empty:
            if self.continuations:
                return self.continuations.popleft()
            raise
        self._prefer_continuation = True
        return request

    @staticmethod
    def _points(model_inputs):
        return sum(model_input["targets"].numel() for model_input in model_inputs)

    def schedule_step(self):
        if self.stop_event.is_set():
            return []
        if self.pending is not None:
            first, self.pending = self.pending, None
        else:
            try:
                first = self._take(block=True)
            except queue.Empty:
                return []
        batch = [first]
        points = self._points(first.model_inputs)
        while len(batch) < self.max_requests and points < self.max_input_points:
            try:
                candidate = self._take()
            except queue.Empty:
                break
            cost = self._points(candidate.model_inputs)
            if points + cost > self.max_input_points:
                self.pending = candidate
                break
            points += cost
            batch.append(candidate)
        return batch
