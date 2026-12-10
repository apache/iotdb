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

from iotdb.Session import Session


def test_one_device_string_request_sorts_stably_by_timestamp():
    session = Session("localhost", 6667)
    times = [3, 1, 1]

    request = session.gen_insert_string_records_of_one_device_request(
        "root.sg.d1",
        times,
        [["s3"], ["s1", "s2"], ["s1"]],
        [["30"], ["20", "21"], ["10"]],
        have_sorted=False,
    )

    assert request.timestamps == [1, 1, 3]
    assert request.measurementsList == [["s1", "s2"], ["s1"], ["s3"]]
    assert request.valuesList == [["20", "21"], ["10"], ["30"]]
    assert times == [3, 1, 1]
